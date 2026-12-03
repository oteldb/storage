// Package promql is an optional adapter that bridges the storage fetch contract
// (query/fetch) to the Prometheus storage.Queryable interface. It does not own a PromQL
// engine: the embedder (e.g. go-faster/oteldb, which already has PromQL/LogQL/TraceQL
// engines) drives its own promql.Engine over the [Queryable] this package returns. The
// storage library proper stops at the fetch seam and stays language- and Prometheus-free;
// this package is the only one importing github.com/prometheus/prometheus, and importing it
// is opt-in.
//
// Condition extraction lives here: matchers use canonical text, with absent labels matched as
// empty strings. Internal labels hidden by projection are checked in this adapter alone.
package promql

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

// msToNs and nsToMs convert between Prometheus' millisecond timeline and the storage
// nanosecond timeline.
const nsPerMs = int64(1e6)

// hiddenLabels are the internal reserved labels folded into a metric series' identity that
// are not part of its PromQL label set (unlike __name__, which is). They are stripped when
// projecting a series to Prometheus labels.
var hiddenLabels = map[string]struct{}{
	string(metric.LabelUnit):        {},
	string(metric.LabelKind):        {},
	string(metric.LabelTemporality): {},
	string(metric.LabelMonotonic):   {},
}

// Queryable adapts a [fetch.Fetcher] (one tenant's engine) to the Prometheus
// storage.Queryable interface for a single tenant.
type Queryable struct {
	fetcher fetch.Fetcher
	tenant  signal.TenantID
	labels  *LabelCache
}

// NewQueryable returns a Prometheus storage.Queryable backed by fetcher for the given tenant. A
// single Queryable reused across queries (the embedder's per-tenant adapter) memoizes label
// projections, so repeated queries pay the projection cost once per series.
//
// Each call allocates a fresh [LabelCache]. An embedder that takes a new fetcher per query (to
// observe the latest head) but wants label projections interned across the engine's lifetime should
// hold a [LabelCache] itself and use [NewQueryableWithCache].
func NewQueryable(fetcher fetch.Fetcher, tenant signal.TenantID) *Queryable {
	return NewQueryableWithCache(fetcher, tenant, NewLabelCache())
}

// NewQueryableWithCache is [NewQueryable] with an explicit, caller-owned [LabelCache]. The cache is
// keyed by content-addressed [signal.SeriesID], so an entry is valid for the life of the series and
// may be shared across Queryables built over different fetchers of the same engine — letting the
// embedder intern label projections for the engine's lifetime rather than per query. The cache is
// safe for concurrent use.
func NewQueryableWithCache(fetcher fetch.Fetcher, tenant signal.TenantID, cache *LabelCache) *Queryable {
	if cache == nil {
		cache = NewLabelCache()
	}
	return &Queryable{fetcher: fetcher, tenant: tenant, labels: cache}
}

// Querier returns a querier over [mint, maxt] (Prometheus milliseconds).
func (q *Queryable) Querier(mint, maxt int64) (storage.Querier, error) {
	return q.QuerierWithScope(mint, maxt, fetch.NewScope())
}

// QuerierWithScope is [Queryable.Querier] bound to a caller-supplied [fetch.Scope], for an embedder
// whose logical query spans more than this querier — its own reads plus the ones it makes here.
// Sharing the scope is what keeps admission from treating those as unrelated queries and blocking
// the caller against its own reservation.
func (q *Queryable) QuerierWithScope(mint, maxt int64, scope *fetch.Scope) (storage.Querier, error) {
	return &querier{
		fetcher: q.fetcher, tenant: q.tenant, mint: mint, maxt: maxt, labels: q.labels, scope: scope,
	}, nil
}

// LabelCache memoizes a series identity's projected Prometheus label set. The projection is a pure
// function of the content-addressed [signal.SeriesID], so a cached entry is always valid; the cache
// is bounded by series cardinality (the same set Prometheus keeps resident). It is safe for
// concurrent use and may be shared across a [Queryable]'s queriers and — via
// [NewQueryableWithCache] — across successive Queryables over the engine's lifetime.
type LabelCache struct {
	mu sync.RWMutex
	m  map[signal.SeriesID]labels.Labels
}

// NewLabelCache returns an empty [LabelCache] ready to share across queries.
func NewLabelCache() *LabelCache { return &LabelCache{m: make(map[signal.SeriesID]labels.Labels)} }

// Len reports the number of interned series projections. It lets an embedder observe the cache's
// resident size (e.g. to expose a metric or decide when to swap in a fresh cache on series churn).
func (c *LabelCache) Len() int {
	c.mu.RLock()
	n := len(c.m)
	c.mu.RUnlock()

	return n
}
func (c *LabelCache) get(id signal.SeriesID) (labels.Labels, bool) {
	c.mu.RLock()
	l, ok := c.m[id]
	c.mu.RUnlock()

	return l, ok
}

func (c *LabelCache) put(id signal.SeriesID, l labels.Labels) {
	c.mu.Lock()
	c.m[id] = l
	c.mu.Unlock()
}

type querier struct {
	fetcher fetch.Fetcher
	tenant  signal.TenantID
	mint    int64
	maxt    int64
	labels  *LabelCache
	// scope names the logical query every request below belongs to. One querier is one session,
	// unless the embedder bound its own via [Queryable.QuerierWithScope].
	scope *fetch.Scope
	// held are the fetched batches whose buffers back the returned series (zero-copy). They are kept
	// alive until [querier.Close] (after the engine has evaluated) and then released, recycling the
	// engine's result buffers via the fetch [fetch.Request.Recycle] lifecycle.
	held []*fetch.Batch
	// lb / scratch are reused across a Select's series to avoid per-series label-builder and per-label
	// text allocations.
	lb      labels.ScratchBuilder
	scratch []byte
	// hashBuf is the reused hash pre-image buffer for the enumeration paths, which receive bare
	// identities (no batch, so no precomputed [signal.SeriesID]) and must re-derive the cache key.
	hashBuf []byte
}

// Select resolves the matchers to series over [mint, maxt]. Visible-label matchers are pushed
// into the fetch request; every fetched series is then re-checked against all matchers
// (with absent labels treated as the empty string) for exact Prometheus semantics.
//
// The returned series are zero-copy: each one's iterator reads its batch's timestamp/value slices
// directly (no per-sample copy or interface boxing). Those buffers stay valid until [querier.Close],
// which releases the batches — opting into the engine's buffer-recycling lifecycle (Recycle).
func (q *querier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	if hints != nil && hints.Func == "series" {
		return q.selectSeries(ctx, sortSeries, matchers)
	}

	req := fetch.Request{
		Tenant:   q.tenant,
		Start:    msToNsClamp(q.mint, math.MinInt64),
		End:      msToNsClamp(q.maxt, math.MaxInt64),
		Matchers: PushableMatchers(matchers),
		Recycle:  true,
		Scope:    q.scope,
	}

	it, err := q.fetcher.Fetch(ctx, req)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	batches, err := fetch.Drain(ctx, it)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	// One backing array of batchSeries for the whole result (the series interfaces point into it),
	// instead of a heap allocation per series. Sized to the upper bound — len(batches) — so appends
	// never reallocate and the &slab[i] pointers stay valid.
	slab := make([]batchSeries, len(batches))
	series := make([]storage.Series, 0, len(batches))

	var warnings annotations.Annotations

	for _, b := range batches {
		lset, ok := q.labels.get(b.ID)
		if !ok {
			lset = q.promLabels(b.Series)
			q.labels.put(b.ID, lset)
		}

		if !MatchesAll(lset, matchers) {
			b.Release() // not part of the result — recycle its buffers now

			continue
		}

		q.held = append(q.held, b) // keep alive until Close; the series aliases its buffers
		bs := &slab[len(series)]
		*bs = batchSeries{labels: lset, ts: b.Timestamps, vs: b.Values, sf: b.ScaleFactors}
		series = append(series, bs)

		if sampled(b.ScaleFactors) {
			warnings.Add(SampledWarning)
		}

		if b.AmbiguousRollup {
			warnings.Add(AmbiguousRollupWarning)
		}
	}

	if sortSeries {
		sort.Slice(series, func(i, j int) bool { return labels.Compare(series[i].Labels(), series[j].Labels()) < 0 })
	}

	return newSliceSeriesSet(series, warnings)
}

// CountSeries counts matching series with a sample in the exact [startMs, endMs] window.
// It uses [fetch.Counter], falling back to Fetch when the capability is absent or a matcher
// refers to an internal label hidden by Prometheus projection.
func (q *querier) CountSeries(ctx context.Context, startMs, endMs int64, matchers ...*labels.Matcher) (uint64, error) {
	pushed := PushableMatchers(matchers)
	if len(pushed) < len(matchers) {
		return q.countSeriesRecheck(ctx, startMs, endMs, matchers, pushed)
	}

	req := fetch.Request{
		Tenant:   q.tenant,
		Start:    msToNsClamp(startMs, math.MinInt64),
		End:      msToNsClamp(endMs, math.MaxInt64),
		Matchers: pushed,
		Scope:    q.scope,
	}

	counter := fetch.CounterOf(q.fetcher)
	if counter == nil {
		counts, err := q.countSingleGrid(ctx, req, nil)
		if !errors.Is(err, fetch.ErrCountGridUnsupported) {
			return counts[""], err
		}
		return q.countSeriesRecheck(ctx, startMs, endMs, matchers, pushed)
	}

	n, err := counter.Count(ctx, req)
	if err != nil {
		return 0, err
	}

	return uint64(n), nil
}

// CountSeriesBy is [querier.CountSeries] grouped by one label: it returns, per distinct value of
// label among the matching series, the number of such series with at least one sample in
// [startMs, endMs] — without materializing samples or label sets. It is the pushdown hook for
// PromQL `count by (label)(<selector>)` (one group per map entry) and
// `count(count by (label)(...))` (the map's length = distinct label values). Series without the
// label are grouped under "" (PromQL's absent-label group).
//
// Matcher pushability and the exact Fetch fallback follow [querier.CountSeries].
func (q *querier) CountSeriesBy(
	ctx context.Context, startMs, endMs int64, label string, matchers ...*labels.Matcher,
) (map[string]uint64, error) {
	pushed := PushableMatchers(matchers)
	if len(pushed) < len(matchers) {
		return q.countSeriesByRecheck(ctx, startMs, endMs, label, matchers, pushed)
	}

	// A fetcher chain without the grouped-count capability (e.g. a multi-child fan-out) takes the
	// exact Fetch-based grouping instead of erroring: the engine picks the pushdown operator at
	// plan time and cannot re-plan mid-query, so this hook must always answer.
	req := fetch.Request{
		Tenant:   q.tenant,
		Start:    msToNsClamp(startMs, math.MinInt64),
		End:      msToNsClamp(endMs, math.MaxInt64),
		Matchers: pushed,
		Scope:    q.scope,
	}

	counter := fetch.GroupCounterOf(q.fetcher)
	if counter == nil {
		counts, err := q.countSingleGrid(ctx, req, []byte(label))
		if !errors.Is(err, fetch.ErrCountGridUnsupported) {
			return counts, err
		}
		return q.countSeriesByRecheck(ctx, startMs, endMs, label, matchers, pushed)
	}

	groups, err := counter.CountBy(ctx, req, []byte(label))
	if err != nil {
		return nil, err
	}

	out := make(map[string]uint64, len(groups))
	for v, n := range groups {
		out[v] = uint64(n)
	}

	return out, nil
}

// LabelValues returns the distinct values of name across the series matching matchers over the
// querier window. It backs the Prometheus /api/v1/label/<name>/values endpoint (and so Grafana's
// metric/label browser). The promql.Engine never calls it for evaluation.
func (q *querier) LabelValues(
	ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher,
) ([]string, annotations.Annotations, error) {
	if lister, pushed, ok := q.labelLister(matchers); ok {
		r := q.labelRequest(q.mint, q.maxt, pushed)
		// One empty string can precede the visible results.
		r.LabelLimit = labelLimit(hints, 1)
		vals, err := lister.LabelValues(ctx, r, []byte(name))
		if err == nil {
			return fetch.LimitLabels(nonEmpty(vals), labelLimit(hints, 0)), nil, nil
		}

		if !errors.Is(err, fetch.ErrLabelsUnsupported) {
			return nil, nil, err
		}
	}

	sets, err := q.seriesLabels(ctx, matchers)
	if err != nil {
		return nil, nil, err
	}

	seen := map[string]struct{}{}
	for _, lset := range sets {
		if v := lset.Get(name); v != "" {
			seen[v] = struct{}{}
		}
	}

	return fetch.LimitLabels(sortedKeys(seen), labelLimit(hints, 0)), nil, nil
}

// LabelNames returns the distinct label names across the series matching matchers over the querier
// window. It backs the Prometheus /api/v1/labels endpoint.
func (q *querier) LabelNames(
	ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher,
) ([]string, annotations.Annotations, error) {
	if lister, pushed, ok := q.labelLister(matchers); ok {
		r := q.labelRequest(q.mint, q.maxt, pushed)
		r.LabelLimit = labelLimit(hints, len(hiddenLabels))
		names, err := lister.LabelNames(ctx, r)
		if err == nil {
			return fetch.LimitLabels(visibleLabels(names), labelLimit(hints, 0)), nil, nil
		}

		if !errors.Is(err, fetch.ErrLabelsUnsupported) {
			return nil, nil, err
		}
	}

	sets, err := q.seriesLabels(ctx, matchers)
	if err != nil {
		return nil, nil, err
	}

	seen := map[string]struct{}{}
	for _, lset := range sets {
		lset.Range(func(l labels.Label) { seen[l.Name] = struct{}{} })
	}

	return fetch.LimitLabels(sortedKeys(seen), labelLimit(hints, 0)), nil, nil
}

// labelLimit leaves room for entries filtered out of the native index result.
func labelLimit(hints *storage.LabelHints, overfetch int) int {
	if hints == nil || hints.Limit <= 0 {
		return 0
	}
	return min(hints.Limit, math.MaxInt-overfetch) + overfetch
}

// nonEmpty drops the empty value from a listing: PromQL treats an empty label value as an absent
// label, so it is never a value of the label (the projection-based path drops it the same way).
func nonEmpty(values []string) []string {
	out := values[:0]
	for _, v := range values {
		if v != "" {
			out = append(out, v)
		}
	}

	return out
}

// visibleLabels drops the internal reserved labels from a storage-side name listing, mirroring what
// the label projection strips when rendering a series (see hiddenLabels). The listing comes from the
// index, which knows nothing of the PromQL label set.
func visibleLabels(names []string) []string {
	out := names[:0]
	for _, n := range names {
		if _, hidden := hiddenLabels[n]; !hidden {
			out = append(out, n)
		}
	}

	return out
}

func (q *querier) Close() error {
	for _, b := range q.held {
		b.Release() // the engine is done evaluating — recycle the result buffers
	}

	q.held = nil

	return nil
}

// labelLister returns the fetcher's label-metadata capability and the lowered matchers, and whether
// it may be used at all: the capability returns strings, not identities, so a matcher that could not
// be pushed into the index has nowhere to be re-checked and the caller must take an identity-based
// path instead (the same rule [querier.CountSeries]' pushdown follows).
func (q *querier) labelLister(matchers []*labels.Matcher) (fetch.LabelLister, []fetch.Matcher, bool) {
	pushed := PushableMatchers(matchers)
	if len(pushed) < len(matchers) {
		return nil, nil, false
	}

	lister := fetch.LabelListerOf(q.fetcher)

	return lister, pushed, lister != nil
}

// promLabels is [PromLabels] reusing the querier's scratch builder + text buffer across a Select's
// series (the per-series result labels are still freshly cloned by ScratchBuilder.Labels).
func (q *querier) promLabels(s signal.Series) labels.Labels {
	return promLabelsInto(&q.lb, &q.scratch, s)
}

// countSeriesRecheck counts matching series by fetching the visible-label subset (pushed) over the
// window and re-checking each resolved series against the full matcher set. A fetch batch is one
// series with its in-window samples already filtered, so a batch that passes [MatchesAll] is one
// matching series with at least one sample in the window.
func (q *querier) countSeriesRecheck(
	ctx context.Context, startMs, endMs int64,
	matchers []*labels.Matcher, pushed []fetch.Matcher,
) (uint64, error) {
	sets, err := q.fetchedLabels(ctx, startMs, endMs, matchers, pushed)
	if err != nil {
		return 0, err
	}

	return uint64(len(sets)), nil
}

// countSeriesByRecheck is [querier.countSeriesRecheck] grouped by one label: it fetches the
// visible-label subset and groups the series that pass the full matcher set by the label's value in
// their Prometheus label set.
func (q *querier) countSeriesByRecheck(
	ctx context.Context, startMs, endMs int64, label string,
	matchers []*labels.Matcher, pushed []fetch.Matcher,
) (map[string]uint64, error) {
	sets, err := q.fetchedLabels(ctx, startMs, endMs, matchers, pushed)
	if err != nil {
		return nil, err
	}

	groups := make(map[string]uint64)
	for _, lset := range sets {
		groups[lset.Get(label)]++
	}

	return groups, nil
}

// seriesLabels resolves the matching series over the querier window and projects each to its
// Prometheus label set. It mirrors Select's matching (push the visible-label matchers, then re-check
// every series against the full set) but keeps only the identities, not the samples.
//
// It prefers the fetcher's [fetch.SeriesLister] capability, which answers from the series index
// alone: the label endpoints need identities only, so a fetch-based answer would decode and copy
// every sample of every matching series to then discard them — cost proportional to
// (cardinality x window) for a list of label values. The seam's time filter is part-granular (a
// series in a window-overlapping part is listed even if its samples sit just outside), which is what
// Prometheus' own block-granular label endpoints return; the exact "has a sample in the window"
// test lives in the count paths, which keep fetching.
func (q *querier) seriesLabels(ctx context.Context, matchers []*labels.Matcher) ([]labels.Labels, error) {
	pushed := PushableMatchers(matchers)

	lister := fetch.SeriesListerOf(q.fetcher)
	if lister == nil {
		return q.fetchedLabels(ctx, q.mint, q.maxt, matchers, pushed)
	}

	series, err := lister.Series(ctx, q.labelRequest(q.mint, q.maxt, pushed))
	if err != nil {
		return nil, err
	}

	out := make([]labels.Labels, 0, len(series))

	for i := range series {
		// The enumeration seam yields bare identities, so the cache key is re-derived here
		// (through a reused buffer) instead of coming from the batch.
		q.hashBuf = series[i].AppendHashInput(q.hashBuf[:0])

		if lset, ok := q.matchedLabels(signal.HashBytes(q.hashBuf), series[i], matchers); ok {
			out = append(out, lset)
		}
	}

	return out, nil
}

// labelRequest is the identity-shaped fetch request the enumeration paths share.
func (q *querier) labelRequest(startMs, endMs int64, pushed []fetch.Matcher) fetch.Request {
	return fetch.Request{
		Tenant:   q.tenant,
		Start:    msToNsClamp(startMs, math.MinInt64),
		End:      msToNsClamp(endMs, math.MaxInt64),
		Matchers: pushed,
		Scope:    q.scope,
	}
}

// fetchedLabels resolves the series matching pushed (the visible-label subset) that have at least one
// sample in [startMs, endMs] — exactly, by fetching them — re-checks each against the full matcher
// set, and returns the label sets that pass, memoized through the querier's [LabelCache]. The count
// rechecks answer a query, not metadata, so they pay the fetch for that exactness.
func (q *querier) fetchedLabels(
	ctx context.Context, startMs, endMs int64, matchers []*labels.Matcher, pushed []fetch.Matcher,
) ([]labels.Labels, error) {
	req := q.labelRequest(startMs, endMs, pushed)

	it, err := q.fetcher.Fetch(ctx, req)
	if err != nil {
		return nil, err
	}

	batches, err := fetch.Drain(ctx, it)
	if err != nil {
		return nil, err
	}

	out := make([]labels.Labels, 0, len(batches))

	for _, b := range batches {
		if lset, ok := q.matchedLabels(b.ID, b.Series, matchers); ok {
			out = append(out, lset)
		}
	}

	return out, nil
}

// matchedLabels projects s to its Prometheus label set (through the [LabelCache], keyed by the
// content-addressed id) and reports whether it passes the full matcher set.
func (q *querier) matchedLabels(
	id signal.SeriesID, s signal.Series, matchers []*labels.Matcher,
) (labels.Labels, bool) {
	lset, ok := q.labels.get(id)
	if !ok {
		lset = q.promLabels(s)
		q.labels.put(id, lset)
	}

	return lset, MatchesAll(lset, matchers)
}

// sortedKeys returns the keys of set in sorted order (Prometheus label APIs return sorted results).
func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}

	sort.Strings(out)

	return out
}

// PushableMatchers lowers visible-label matchers, including absent and negated predicates.
// Hidden internal labels remain subject to [MatchesAll] after projection.
func PushableMatchers(ms []*labels.Matcher) []fetch.Matcher {
	out := make([]fetch.Matcher, 0, len(ms))
	for _, m := range ms {
		if _, hidden := hiddenLabels[m.Name]; hidden {
			continue
		}

		fm := fetch.Matcher{Name: []byte(m.Name), Match: valuePredicate(m), StringValues: matcherStrings(m)}
		if m.Type == labels.MatchEqual && !m.Matches("") {
			// Equality is serializable and exact: let the cluster fan-out push it to peers.
			fm.Spec = &fetch.EqualMatcher{Name: m.Name, Value: m.Value}
		}

		out = append(out, fm)
	}

	return out
}

// valuePredicate lowers a Prometheus matcher to a fetch predicate over the typed value: the
// value's canonical text projection is matched by the matcher.
func valuePredicate(m *labels.Matcher) func(signal.Value) bool {
	return func(v signal.Value) bool {
		if v.Kind() == signal.KindStr {
			return m.Matches(string(v.Str()))
		}
		return m.Matches(string(v.AppendText(nil)))
	}
}

// MatchesAll reports whether a series' labels satisfy every matcher, treating an absent
// label as the empty string (Prometheus semantics). It is the post-fetch re-check companion to
// [PushableMatchers]: exported so an embedder's pushdown path re-checks the full matcher set the
// same way [Queryable] does.
func MatchesAll(lset labels.Labels, ms []*labels.Matcher) bool {
	for _, m := range ms {
		if !m.Matches(lset.Get(m.Name)) {
			return false
		}
	}

	return true
}

// PromLabels projects a storage series identity to a Prometheus label set: every resource,
// scope, and (folded) point attribute becomes a label, with the internal reserved labels
// (except __name__) hidden. Scope name/version are exposed under the otel.scope.* keys, the
// same labels the head indexes.
//
// PromLabels is exported so an embedder can render a [signal.Series] (e.g. the identity carried
// alongside an [github.com/oteldb/storage.Storage.AggregateMetrics] result) as PromQL labels
// without duplicating this projection.
func PromLabels(s signal.Series) labels.Labels {
	var (
		b       labels.ScratchBuilder
		scratch []byte
	)

	return promLabelsInto(&b, &scratch, s)
}

// promLabelsInto is [PromLabels] writing through a caller-owned scratch builder and text buffer so a
// loop over many series reuses both (only ScratchBuilder.Labels' final clone is per-series). The
// builder is reset on entry; scratch holds the most recent label's encoded text between calls.
func promLabelsInto(b *labels.ScratchBuilder, scratch *[]byte, s signal.Series) labels.Labels {
	b.Reset()

	add := func(name string, v signal.Value) {
		if _, hidden := hiddenLabels[name]; hidden {
			return
		}

		*scratch = v.AppendText((*scratch)[:0])
		b.Add(name, string(*scratch))
	}

	for i := range s.Resource.Attributes {
		add(string(s.Resource.Attributes[i].Key), s.Resource.Attributes[i].Value)
	}

	if len(s.Scope.Name) > 0 {
		b.Add(signal.LabelScopeName, string(s.Scope.Name))
	}

	if len(s.Scope.Version) > 0 {
		b.Add(signal.LabelScopeVersion, string(s.Scope.Version))
	}

	for i := range s.Scope.Attributes {
		add(string(s.Scope.Attributes[i].Key), s.Scope.Attributes[i].Value)
	}

	for i := range s.Attributes {
		add(string(s.Attributes[i].Key), s.Attributes[i].Value)
	}

	b.Sort()

	return b.Labels()
}

func msToNsClamp(ms, clamp int64) int64 {
	// Any ms outside the range representable in nanoseconds collapses to the open-ended clamp:
	// otherwise ms*nsPerMs overflows into a garbage window. This covers the MinInt64/MaxInt64
	// sentinels and the Prometheus MinTime/MaxTime an unbounded label/metadata query arrives with.
	const maxMs = math.MaxInt64 / nsPerMs
	if ms < -maxMs || ms > maxMs {
		return clamp
	}

	return ms * nsPerMs
}

// batchSeries is a zero-copy storage.Series over a fetch batch: its iterator reads the batch's
// timestamp/value slices directly (converting the storage ns timeline to Prometheus ms on the fly),
// so a Select materializes no per-sample copy or interface boxing. The aliased buffers stay valid
// until the producing querier is closed (which releases the batch).
type batchSeries struct {
	labels labels.Labels
	ts     []int64
	vs     []float64
	sf     []float64
}

func (s *batchSeries) Labels() labels.Labels   { return s.labels }
func (s *batchSeries) ScaleFactors() []float64 { return s.sf }

func (s *batchSeries) Iterator(it chunkenc.Iterator) chunkenc.Iterator {
	if r, ok := it.(*batchSeriesIterator); ok { // reuse the engine's recycled iterator
		r.reset(s.ts, s.vs)

		return r
	}

	r := &batchSeriesIterator{}
	r.reset(s.ts, s.vs)

	return r
}

// batchSeriesIterator is a float-only chunkenc.Iterator over a batch's parallel ts/value slices.
type batchSeriesIterator struct {
	ts []int64
	vs []float64
	i  int
}

func (it *batchSeriesIterator) Next() chunkenc.ValueType {
	if it.i+1 < len(it.ts) {
		it.i++

		return chunkenc.ValFloat
	}

	it.i = len(it.ts)

	return chunkenc.ValNone
}

//nolint:govet // chunkenc.Iterator.Seek's signature (int64) ValueType is not io.Seeker's.
func (it *batchSeriesIterator) Seek(t int64) chunkenc.ValueType {
	if it.i < 0 {
		it.i = 0
	}

	for ; it.i < len(it.ts); it.i++ {
		if it.ts[it.i]/nsPerMs >= t {
			return chunkenc.ValFloat
		}
	}

	return chunkenc.ValNone
}

func (it *batchSeriesIterator) At() (int64, float64) { return it.ts[it.i] / nsPerMs, it.vs[it.i] }
func (it *batchSeriesIterator) AtT() int64           { return it.ts[it.i] / nsPerMs }
func (*batchSeriesIterator) AtST() int64             { return 0 } // float-only: no start timestamp

func (*batchSeriesIterator) AtHistogram(*histogram.Histogram) (int64, *histogram.Histogram) {
	return 0, nil
}

func (*batchSeriesIterator) AtFloatHistogram(*histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return 0, nil
}

func (*batchSeriesIterator) Err() error { return nil }

func (it *batchSeriesIterator) reset(ts []int64, vs []float64) {
	it.ts, it.vs, it.i = ts, vs, -1
}

// sliceSeriesSet is a storage.SeriesSet over a fixed slice of series.
type sliceSeriesSet struct {
	series   []storage.Series
	warnings annotations.Annotations
	i        int
}

func newSliceSeriesSet(series []storage.Series, warnings annotations.Annotations) *sliceSeriesSet {
	return &sliceSeriesSet{series: series, warnings: warnings, i: -1}
}

func (s *sliceSeriesSet) Next() bool {
	s.i++

	return s.i < len(s.series)
}

func (s *sliceSeriesSet) At() storage.Series                { return s.series[s.i] }
func (s *sliceSeriesSet) Err() error                        { return nil }
func (s *sliceSeriesSet) Warnings() annotations.Annotations { return s.warnings }
