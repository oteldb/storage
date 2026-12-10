// Package fetch is the storage seam: the contract every query language compiles to and
// every data source (head, parts, cluster fan-out) implements. A [Request] of label
// matchers + a time window resolves to an [Iterator] of lazily-produced [Batch]es.
//
// The contract is dual-shape. For metrics, a batch is one matching series carrying its sample
// columns. For logs, label Matchers resolve a stream and columnar Conditions filter its records;
// a batch carries the per-record Columns. Projection narrows the materialized columns and an
// optional SecondPass post-filters. Nested reconstruction (traces) extends it later; the seam
// stays the same.
package fetch

import (
	"context"
	"errors"
	"io"

	"github.com/oteldb/storage/signal"
)

// Matcher is one label condition: the predicate Match selects which values of the
// attribute Name satisfy it. The condition is a **callback**, not an operator enum, so
// the contract carries no query-language semantics — a language supplies the predicate (a
// compiled regexp, an exact compare, a typed numeric range, a custom rule) over the typed
// [signal.Value]. A [Fetcher] applies Match while scanning the label's distinct values.
//
// Negation and absent-label semantics compose in the predicate, which is the only place a
// language can express them through this seam: a series that does not carry Name at all is
// offered [signal.EmptyValue] ([signal.KindEmpty], distinct from an empty string), and a matcher
// that accepts it selects those series too. A matcher that wants only series carrying a concrete
// value must therefore reject [signal.KindEmpty] — which also keeps [Matcher.Spec] pushdown
// sound, since an equality asserts the label is present.
type Matcher struct {
	Name  []byte
	Match func(value signal.Value) bool

	// Spec is an optional **serializable** form of an equality predicate, set by the language
	// layer when Match is an exact compare. It lets the cluster fan-out push a selective
	// matcher (e.g. `__name__="metric"`) to a peer node — the Match closure cannot cross the
	// wire. It is metadata only: a [Fetcher] always matches via Match; a peer reconstructs an
	// equivalent closure from Spec. Other predicates can carry StringValues as a necessary hint,
	// with the full predicate left to the requester's recheck.
	Spec *EqualMatcher

	// StringValues is a necessary finite-set hint for string-valued labels. Every string Match
	// accepts must belong to this sorted, deduplicated set; nil or empty means no hint. Non-string
	// values, including absent labels, remain unconstrained and require the original callback.
	// Unlike Spec this hint is not equivalent to Match and cannot make a remote limit or count exact.
	StringValues [][]byte
}

// EqualMatcher is the serializable form of an exact label-equality predicate (see
// [Matcher.Spec]). [EqualMatcher.Predicate] reconstructs the equivalent [Matcher.Match].
type EqualMatcher struct {
	Name  string
	Value string
}

// Predicate returns the Match closure equivalent to this equality: the label's canonical text
// projection equals Value (the same comparison the language layer's exact matcher makes).
func (m EqualMatcher) Predicate() func(signal.Value) bool {
	return func(v signal.Value) bool { return string(v.AppendText(nil)) == m.Value }
}

// Request selects series for a tenant within an inclusive time window, filtered by all
// matchers (their intersection).
//
// The contract is **dual-shape** (DESIGN §7): Matchers resolve identity over the postings index
// (a metric series, a log stream), while Conditions filter the per-record columns *within* that
// identity (a log record's severity, body, attributes). Metrics use only Matchers; logs use both.
// The columnar fields are all zero-valued for a metrics request, so the metrics path is unaffected.
type Request struct {
	Tenant     signal.TenantID
	Signal     signal.Signal // 0 ⇒ metric (the default vertical); Log for the logs read path
	Start, End int64         // unix nanos, inclusive
	Matchers   []Matcher

	// Conditions are columnar predicates applied per record (logs). Each names a column and
	// carries an operator-free Match callback over the row's typed value (mirroring Matcher).
	Conditions []Condition
	// AllConditions, when true, ANDs the conditions; a fetcher may still return a superset (an
	// approximate index like a bloom is re-checked by the requester). False ⇒ the fetcher need
	// not apply them at all (pure fetch-all; the caller filters).
	AllConditions bool
	// ConcurrentConditions permits concurrent calls to Condition.Match within one fetch.
	// Leave false for callbacks with private mutable scratch.
	ConcurrentConditions bool
	// BloomHints are additional required tokens used to prune whole parts. The caller
	// verifies the row predicate on any returned candidates.
	BloomHints []BloomHint
	// RequiredLogLabels names labels that must exist in a stored log record or its stream.
	// Record engines may prune whole parts, including by normalized attribute aliases. Callers
	// must exclude synthesized labels and retain their exact predicates.
	RequiredLogLabels []string
	// Projection names the columns to materialize for surviving rows (the second pass). Empty ⇒
	// the fetcher's default column set. Filter columns are decoded regardless of Projection.
	Projection []string
	// LogBodyProjectionLabels allows storage to return timestamps, stream identity and body
	// when the selected log records have none of these normalized record-attribute keys.
	// Leave Projection empty and include every label that needs its original record value.
	LogBodyProjectionLabels []string
	// SecondPass, when set, is an engine-side row filter applied after the column Conditions —
	// for predicates not expressible as a single-column Match (e.g. a per-record attribute
	// decoded from the serialized attrs column). It sees the candidate row's materialized Batch.
	SecondPass func(*Batch) bool

	// Limit, when > 0, bounds the records returned to the most recent (Reverse) or oldest by
	// timestamp across all matched streams — the ordered top-N pushdown for limited log queries.
	// The result is a SUPERSET: the fetcher returns the Limit rows beyond the boundary timestamp
	// plus any rows that tie at that boundary, so a caller applying its own exact ordering+limit
	// never loses a boundary row (the fetch contract already permits a superset). It composes with
	// Matchers/Conditions/SecondPass — filtering happens first, the limit selects over survivors.
	// 0 ⇒ unlimited (every matching record). Honored by the record engine (logs/traces/profiles);
	// the metric engine ignores it (PromQL needs every sample).
	Limit int
	// Reverse selects the Limit direction: true keeps the newest records (largest timestamps, the
	// usual log-query default); false keeps the oldest. Ignored when Limit == 0.
	Reverse bool

	// LabelLimit bounds the sorted distinct result of LabelLister. A nonpositive value is unlimited.
	LabelLimit int

	// Recycle opts the fetch into buffer pooling: the caller promises to call [Batch.Release] on
	// each returned batch once done with it, so the engine may hand out (and later reuse) pooled
	// result buffers. Default false — the engine allocates fresh buffers and the caller need not
	// release (so the non-recycling path takes no pool overhead at all). Misuse (reading a batch
	// after Release, or not releasing while Recycle is set) only forfeits the reuse, except that
	// reading after Release is undefined — never do it.
	Recycle bool

	// Scope names the logical query this read belongs to, so admission control can recognize a
	// caller that keeps several reads open at once instead of treating each as a stranger. Nil
	// (the default) is one read standing alone. See [Scope].
	Scope *Scope
}

// BloomHint requires every token to be present in a part's full-text column Bloom.
type BloomHint struct {
	Column string
	Tokens [][]byte
}

// Condition is one columnar predicate (logs): the rows whose value in column Column satisfy
// Match. Like [Matcher] it is operator-free — the language layer supplies the predicate.
//
// A row that does not carry Column at all (no such fixed column, or no such per-record attribute)
// is offered to Match as [signal.EmptyValue] — which [signal.Value.Kind] reports as
// [signal.KindEmpty], distinct from an empty string. Absence is a value the predicate judges, not a
// non-match the engine decides: a negation ("column != x") or an is-unset predicate must see those
// rows. A predicate that only accepts a concrete value must therefore reject [signal.KindEmpty] —
// which also keeps the hints below sound, since a pruning hint asserts a value is present.
//
// Optional hints let a fetcher prune whole parts before scanning (the engine
// always re-checks Match per row, so a hint only ever skips work, never changes results):
//   - Tokens: the tokens a full-text column value must contain (lowercased) — consulted against a
//     per-part token bloom for a `contains` condition (an empty Tokens ⇒ not full-text).
//   - Equal: an exact column=value equality — consulted against a per-part value bloom. For a
//     per-record attribute condition, Column is the attribute key and Equal carries key=value.
//   - AnyEqual: the same equality widened to a set of values (see below).
//   - Int64Range: physical signed integer bounds, checked against persisted column extrema.
type Condition struct {
	Column string
	Match  func(value signal.Value) bool
	Tokens [][]byte
	Equal  *EqualMatcher

	// Text describes a serializable necessary test for Match. The owner can use it to filter
	// rows before returning them. The requester still rechecks Match for older peers.
	Text *TextPredicate

	// AnyEqual is the set-membership hint: the column's value must equal one of these members. It
	// exists because an N-value equality is otherwise expressible only as a Match closure, which
	// reaches neither the per-part equality bloom nor a dictionary-level test — see
	// [AnyEqualSet] and the file comment in anyequal.go.
	//
	// It is a **disjunction inside one condition**: a part survives when *any* member may be
	// present, where several conditions AND. So it cannot be expressed by passing N conditions.
	//
	// Like Equal it is a superset hint, not a replacement for Match: a row Match accepts must have
	// its column value in the set, which lets a fetcher reject a non-member outright while a member
	// is still verified through Match. Members are compared against the value's canonical text
	// projection (for a byte column, the cell's raw bytes), the same comparison
	// [EqualMatcher.Predicate] makes; for a per-record attribute condition, Column is the attribute
	// key and the members are its candidate values.
	//
	// The set must be sorted ascending and deduplicated — build it with [AnyEqualSet]. **A nil and
	// an empty set mean the same thing: no hint.** They are not distinguished, because a caller
	// that builds the set by appending over an empty candidate list gets one or the other depending
	// on how it was written, and that must not silently change the semantics. A genuinely empty
	// membership predicate still matches nothing, because Match decides — its closure rejects every
	// row.
	AnyEqual [][]byte

	// Int64Range applies only to a fixed physical int64 column. Every value Match accepts must
	// lie inside it and Match must reject absence. Attribute keys, including keys colliding with
	// physical column names, and logical floats encoded as integer bits must not carry this hint.
	// Missing columns or unsupported statistics retain candidates. Match remains authoritative.
	Int64Range *Int64Range

	// PhysicalColumn asserts that Column names a fixed column, never a per-record attribute.
	// Routed fetches may preserve projection when every condition makes this claim and its
	// column is explicitly projected. Match remains authoritative; no row limit is pushed.
	PhysicalColumn bool
}

// Batch is one matching identity (a metric series, or a log stream) and its rows within the
// request window. For metrics the rows are (Timestamps, Values) samples. For logs the rows are
// the per-record Columns (the projected set); Timestamps still carries each record's time.
type Batch struct {
	ID         signal.SeriesID
	Series     signal.Series
	Timestamps []int64
	Values     []float64

	// ScaleFactors carries each sample's weight (metrics only): a kept sample with
	// ScaleFactors[i] = N "represents" N original samples — the ones budgeted sampling dropped
	// (DESIGN §8a), or, for an Avg downsample representative, the samples its bucket held (so a
	// weighted mean over representatives is the mean of the raw samples). It is nil when every
	// weight is 1, so the common path is unaffected; when non-nil its length matches Values.
	// The storage layer only *carries* the
	// weight — an embedder's aggregation multiplies it back into count/sum/rate to stay unbiased
	// (a gauge read ignores it). Use [Batch.ScaleFactor] to read it with the nil default.
	ScaleFactors []float64

	// AmbiguousRollup reports (metrics only) that at some timestamp the series held downsample
	// representatives rolled up with different aggregations, which cannot be combined: the read
	// returned one aggregation's and left the others out. Only parts written under different
	// downsampling policies for one tenant, such as nodes mid-rollout, produce it. The storage
	// counts it as storage.fetch.rollup_ambiguous_ties. A decorator that merges batches ORs it,
	// and one that retains a batch copies it; the cluster fan-out frame does not carry it.
	AmbiguousRollup bool

	// Columns are the materialized per-record columns (logs); nil for metrics. Each column's
	// length matches Timestamps. The named layout is the engine's (e.g. severity, body, attrs).
	Columns []NamedColumn

	// release, when set by the producing fetcher, returns the batch's buffers to a pool. It takes the
	// batch so the producer can use one shared closure for every batch (no per-batch allocation),
	// reading the buffers off b. A nil hook (the default) means the GC reclaims, exactly as before.
	release func(*Batch)

	// recycleState is an opaque handle a producer attaches so its shared release closure can recover
	// the pool entry backing this batch when that entry is more than the batch's own slices — e.g.
	// the record engine's per-stream accumulator (a *recordCols whose columns back Columns). Holding
	// a pointer here costs no allocation (it fits the interface word). nil for producers (metrics)
	// whose buffers are recoverable directly from the batch.
	recycleState any
}

// SetRelease installs the buffer-reclamation hook a producing fetcher uses to pool a batch's
// backing slices. The producer passes one shared closure (it reads the buffers from the batch), so
// installing it costs no per-batch allocation. Only the fetcher that allocated the buffers sets it.
func (b *Batch) SetRelease(fn func(*Batch)) { b.release = fn }

// SetReleaseState attaches an opaque pool handle (see [Batch.recycleState]) that the release hook
// recovers via [Batch.ReleaseState]. A producer uses it when the pool entry backing the batch isn't
// the batch's own slices (the record engine's accumulator). Pass a pointer to avoid allocation.
func (b *Batch) SetReleaseState(s any) { b.recycleState = s }

// ReleaseState returns the handle set by [Batch.SetReleaseState] (nil if none). The producer's
// shared release closure type-asserts it back to recover the pooled entry.
func (b *Batch) ReleaseState() any { return b.recycleState }

// Release returns the batch's backing buffers to the producer's pool, if it set a hook. It is
// **opt-in**: a consumer done with a batch may call it to enable reuse; one that never does simply
// lets the GC reclaim (identical to the pre-hook behavior — no allocation is added to the
// non-releasing path). After Release the batch and its slices MUST NOT be read or retained. Release
// is idempotent and safe on a nil-hook batch.
//
// Pass-through decorators ([Merge] with one child, split, cluster fan-out) forward the hook
// unchanged. A decorator that *retains* a batch (the results cache, or a multi-child merge) deep-
// copies it, so the copy has no hook and the original is safe to release.
func (b *Batch) Release() {
	if b.release != nil {
		b.release(b)
		b.release = nil
		b.recycleState = nil
	}
}

// ScaleFactor returns sample i's lossy-sampling weight, defaulting to 1 when no sampling occurred
// (ScaleFactors is nil). It is the safe accessor for consumers that honor the weight.
func (b *Batch) ScaleFactor(i int) float64 {
	if b.ScaleFactors == nil {
		return 1
	}

	return b.ScaleFactors[i]
}

// ColumnKind is the physical kind of a [NamedColumn]: which typed slice is the live one. It
// mirrors the persisted block.Kind of the column a batch materializes, but is a separate type so
// the query layer does not depend on the storage layer and so the zero value is invalid rather
// than a valid kind — a column built without a kind is a bug, and every switch on ColumnKind must
// reject it explicitly instead of guessing.
type ColumnKind uint8

const (
	// KindUnknown is the invalid zero value: a column whose kind was never set.
	KindUnknown ColumnKind = iota
	// KindInt64 marks Int64 as the live slice.
	KindInt64
	// KindFloat64 marks Float64 as the live slice.
	KindFloat64
	// KindBytes marks Bytes as the live slice.
	KindBytes
)

func (k ColumnKind) String() string {
	switch k {
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	case KindBytes:
		return "bytes"
	case KindUnknown:
		return "unknown"
	default:
		return "invalid"
	}
}

// Valid reports whether k names a kind [NamedColumn] can carry.
func (k ColumnKind) Valid() bool { return k >= KindInt64 && k <= KindBytes }

// NamedColumn is one materialized column of a log [Batch]: its name, its physical [ColumnKind],
// and the one typed slice that kind selects (Int64/Float64/Bytes). Row i of the batch is
// Int64[i] / Float64[i] / Bytes[i] for that column.
//
// Kind is authoritative: a consumer must switch on it rather than test which slice is non-nil,
// since an *empty* column of any kind has a nil (or zero-length) slice and is otherwise
// indistinguishable from an empty column of every other kind. A column absent from
// [Batch.Columns] is absent; an empty column present in it keeps its kind. The zero Kind
// ([KindUnknown]) is never valid, so a column built by code that does not set one is rejected
// instead of silently taken for an int64 column.
type NamedColumn struct {
	Name    string
	Kind    ColumnKind
	Int64   []int64
	Float64 []float64
	Bytes   [][]byte
}

// Int64Column builds an int64 [NamedColumn].
func Int64Column(name string, vals []int64) NamedColumn {
	return NamedColumn{Name: name, Kind: KindInt64, Int64: vals}
}

// Float64Column builds a float64 [NamedColumn].
func Float64Column(name string, vals []float64) NamedColumn {
	return NamedColumn{Name: name, Kind: KindFloat64, Float64: vals}
}

// BytesColumn builds a byte-string [NamedColumn].
func BytesColumn(name string, vals [][]byte) NamedColumn {
	return NamedColumn{Name: name, Kind: KindBytes, Bytes: vals}
}

// Len returns the column's row count, taken from the slice its [ColumnKind] selects (0 for an
// unknown kind).
func (c NamedColumn) Len() int {
	switch c.Kind {
	case KindInt64:
		return len(c.Int64)
	case KindFloat64:
		return len(c.Float64)
	case KindBytes:
		return len(c.Bytes)
	case KindUnknown:
		return 0
	default:
		return 0
	}
}

// Column returns the named column of the batch and whether it is present.
func (b *Batch) Column(name string) (NamedColumn, bool) {
	for i := range b.Columns {
		if b.Columns[i].Name == name {
			return b.Columns[i], true
		}
	}

	return NamedColumn{}, false
}

// Iterator yields batches lazily; Next returns (nil, io.EOF) at the end.
type Iterator interface {
	Next(ctx context.Context) (*Batch, error)
	Close() error
}

// Fetcher resolves a [Request] to an [Iterator]. It is implemented by the head, each
// part, and (later) the cluster fan-out.
type Fetcher interface {
	Fetch(ctx context.Context, r Request) (Iterator, error)
}

// Counter is an optional [Fetcher] capability: it returns the number of series matching
// r.Matchers with at least one sample in [r.Start, r.End] without materializing samples or
// labels. It backs the PromQL `count(<selector>)` pushdown. A Fetcher that does not implement
// it simply opts out of the pushdown (the caller falls back to Fetch).
type Counter interface {
	Count(ctx context.Context, r Request) (int, error)
}

// GroupCounter is an optional [Fetcher] capability, the grouped variant of [Counter]: CountBy
// returns, for each distinct canonical-text value of the label among the series matching
// r.Matchers, how many of them have at least one sample in [r.Start, r.End] — without
// materializing samples or projecting labels into results. It backs the PromQL
// `count by (label)(<selector>)` pushdown (and, via the map's length,
// `count(count by (label)(...))` = distinct label values). Matched series without the label group
// under the "" key. A Fetcher that does not implement it opts out of the pushdown (the caller
// falls back to Fetch).
type GroupCounter interface {
	CountBy(ctx context.Context, r Request, label []byte) (map[string]int, error)
}

// GroupCounterOf is [CounterOf] for the grouped-count capability: it walks the wrapper chain (via
// [Unwraper]) starting at f and returns the first [GroupCounter], or nil if none.
func GroupCounterOf(f Fetcher) GroupCounter {
	for f != nil {
		if c, ok := f.(GroupCounter); ok {
			return c
		}

		u, ok := f.(Unwraper)
		if !ok {
			return nil
		}

		f = u.Unwrap()
	}

	return nil
}

// Unwraper is implemented by Fetcher decorators that wrap a single inner Fetcher (logging,
// caching, scoping, splitting). Multi-child fan-outs (merge, remote) are NOT Unwrapers — their
// count semantics are not a simple delegation, so [CounterOf] opts them out of the pushdown.
type Unwraper interface {
	Unwrap() Fetcher
}

// CounterOf walks the wrapper chain (via [Unwraper]) starting at f and returns the first
// [Counter] it finds, or nil if none. This lets a queryable reach the engine's Count through
// the decorators that wrap it (seed/scoped/cache/split) without each one having to re-declare
// Count, while multi-child fan-outs (which would need dedup-aware counting) correctly opt out.
func CounterOf(f Fetcher) Counter {
	for f != nil {
		if c, ok := f.(Counter); ok {
			return c
		}

		u, ok := f.(Unwraper)
		if !ok {
			return nil
		}

		f = u.Unwrap()
	}

	return nil
}

// SeriesLister is an optional [Fetcher] capability: it returns the identities of the series
// matching r.Matchers that hold samples in [r.Start, r.End], **ascending by series id** (the
// content hash of the identity) and deduplicated — the same order and dedup [Iterator] promises, so
// a lister's output composes as a child of another lister. [SortSeries] restores that order for a
// producer that gathers out of order.
//
// The window filter may be **coarser than exact** (a producer may answer at part granularity, so a
// series whose samples sit just outside the window can be listed); the capability is for metadata,
// where Prometheus itself is block-granular. A caller needing the exact "has a sample in the window"
// test must fetch (or use [Counter]).
// It backs the label endpoints (label names/values, /series), whose answer is a list of strings but
// whose fetch-based implementation would decode every sample of every matching series — an
// unmatched selector then costs (cardinality x window). A Fetcher that does not implement it opts
// out (the caller falls back to Fetch).
//
// The returned identities may alias source-owned memory; copy them to retain.
type SeriesLister interface {
	Series(ctx context.Context, r Request) ([]signal.Series, error)
}

// SortSeries sorts identities ascending by series id (the content hash of the identity), in place,
// and returns the slice — the order [SeriesLister] promises. It is exported for producers that
// gather identities out of order (a cluster shard gather concatenates per-shard results).
func SortSeries(series []signal.Series) []signal.Series {
	l := newSeriesList(series)

	return l.series
}

// SeriesListerOf is [CounterOf] for the series-enumeration capability: it walks the wrapper chain
// (via [Unwraper]) starting at f and returns the first [SeriesLister], or nil if none.
func SeriesListerOf(f Fetcher) SeriesLister {
	for f != nil {
		if l, ok := f.(SeriesLister); ok {
			return l
		}

		u, ok := f.(Unwraper)
		if !ok {
			return nil
		}

		f = u.Unwrap()
	}

	return nil
}

// LabelLister is an optional [Fetcher] capability, the label-metadata twin of [SeriesLister]: it
// returns the distinct label names, or one name's distinct canonical-text values, across the series
// matching r.Matchers that hold samples in [r.Start, r.End] — sorted and deduplicated.
// With a positive r.LabelLimit, a producer may return the lexicographically first r.LabelLimit
// strings. Older producers may return the whole set, which the caller can truncate.
//
// It exists because the answer is a handful of strings while the identity set behind it can be
// millions: a producer backed by an inverted index answers an unmatched query in O(distinct values)
// without materializing a single identity. Callers must therefore pass **only pushable matchers**
// (the producer returns no identities, so the caller cannot re-check a matcher it could not push);
// with a non-pushable matcher, fall back to [SeriesLister] or Fetch. The window filter is coarse in
// the same way [SeriesLister]'s is.
type LabelLister interface {
	LabelNames(ctx context.Context, r Request) ([]string, error)
	LabelValues(ctx context.Context, r Request, name []byte) ([]string, error)
}

// LimitLabels returns a prefix of a sorted, deduplicated label listing.
func LimitLabels(values []string, limit int) []string {
	if limit > 0 && len(values) > limit {
		return values[:limit]
	}
	return values
}

// ErrLabelsUnsupported reports that a [LabelLister] cannot answer this chain — a fan-out whose
// children are not all capable, where answering from the capable subset would silently drop the
// others' labels. The caller falls back to an identity- or fetch-based path.
var ErrLabelsUnsupported = errors.New("fetch: label listing unsupported by this fetcher")

// LabelListerOf is [CounterOf] for the label-metadata capability: it walks the wrapper chain (via
// [Unwraper]) starting at f and returns the first [LabelLister], or nil if none.
func LabelListerOf(f Fetcher) LabelLister {
	for f != nil {
		if l, ok := f.(LabelLister); ok {
			return l
		}

		u, ok := f.(Unwraper)
		if !ok {
			return nil
		}

		f = u.Unwrap()
	}

	return nil
}

// SliceIterator is an [Iterator] over a fixed slice of batches — for simple fetchers and
// tests.
type SliceIterator struct {
	batches []*Batch
	i       int
}

// NewSliceIterator returns an iterator over batches.
func NewSliceIterator(batches []*Batch) *SliceIterator {
	return &SliceIterator{batches: batches}
}

// Next returns the next batch, or (nil, io.EOF) when exhausted.
func (it *SliceIterator) Next(context.Context) (*Batch, error) {
	if it.i >= len(it.batches) {
		return nil, io.EOF
	}

	b := it.batches[it.i]
	it.i++

	return b, nil
}

// Close releases the iterator (a no-op for a slice).
func (it *SliceIterator) Close() error { return nil }

// Drain reads an iterator to completion and returns all batches. It **closes** the iterator: a
// streaming producer holds resources for the whole iteration (an engine fetch pins the parts it
// reads and reserves decode memory until Close), and draining is the end of it. Close is
// idempotent, so a caller with its own `defer it.Close()` stays correct. The returned batches
// remain valid — a producer's Close never touches the buffers it handed out.
//
// Draining defeats the streaming contract by design (it materializes every batch); use it only
// where the consumer genuinely needs the whole result set at once.
func Drain(ctx context.Context, it Iterator) ([]*Batch, error) {
	var out []*Batch

	for {
		b, err := it.Next(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return out, it.Close()
			}

			_ = it.Close()

			return out, err
		}

		out = append(out, b)
	}
}
