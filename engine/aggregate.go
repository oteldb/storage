package engine

import (
	"cmp"
	"context"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// startAggregateSpan opens the span for an aggregate read. Every aggregate path shares the same
// shape — plan, decide whether the stats sidecars can answer it, then fold each series — so they
// share one span helper and one attribute vocabulary with [Engine.Fetch]'s.
func (e *Engine) startAggregateSpan(ctx context.Context, name string) (context.Context, trace.Span) {
	//nolint:spancheck // the caller ends the returned span.
	return e.cfg.Obs.Tracer.Start(ctx, name,
		trace.WithAttributes(attribute.String("storage.prefix", e.cfg.Prefix)))
}

// aggregatePlanAttrs describes what an aggregate read is about to do. storage.stats_pushdown_reason
// is the one that matters when it is slow: anything but "ok" means every matched series decodes its
// value column instead of folding the parts' precomputed sidecars, and the value names which of the
// three unrelated conditions caused it. storage.stats_pushdown_parts counts the sources that
// tripped it, so an operator can tell one straggling part from a store whose layout never pushes
// down.
func aggregatePlanAttrs(ids []signal.SeriesID, plan *enginePlan, d pushdownDecision) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int("storage.series_matched", len(ids)),
		attribute.Int("storage.parts_scanned", len(plan.liveParts)),
		attribute.String("storage.stats_pushdown_reason", string(d.reason)),
		attribute.Int("storage.stats_pushdown_parts", d.parts),
	}
}

// pushdownReason names why an aggregate read does or does not fold parts from their stats sidecars.
type pushdownReason string

const (
	pushdownOK               pushdownReason = "ok"
	pushdownGridUnusable     pushdownReason = "grid_unusable"     // window is not a whole multiple of the step
	pushdownPartialCoverage  pushdownReason = "partial_coverage"  // a part reaches outside the request range
	pushdownOverlappingParts pushdownReason = "overlapping_parts" // sources overlap in time
)

// pushdownDecision is [aggPushdownCheck]'s verdict together with how many sources tripped it: the
// partially covered parts, or the sources that overlap their predecessor in time (each in-memory
// tier is one such source). Zero for "ok" and for a grid that cannot be used at all.
type pushdownDecision struct {
	reason pushdownReason
	parts  int
}

func (d pushdownDecision) safe() bool { return d.reason == pushdownOK }

// AggregateRange returns a per-series aggregate (count, sum, min, max — enough for avg) over
// [r.Start, r.End] for the series matching r.Matchers. It is the aggregate-pushdown read path:
// for parts the range fully covers, it folds each part's precomputed stats sidecar instead of
// decoding the value column — so an aggregate over many points returns one number per series for
// almost no I/O — and falls back to decoding + merging when that would not be exact (a part only
// partially in range, parts overlapping in time so timestamps could be duplicated, or a sampled/
// sidecar-less part). The fast path is taken in the common compacted, time-disjoint case.
//
// Series with no sample in the window are omitted from the result.
func (e *Engine) AggregateRange(ctx context.Context, r fetch.Request) (map[signal.SeriesID]SeriesAgg, error) {
	ctx, span := e.startAggregateSpan(ctx, "engine.aggregateRange")
	defer span.End()

	plan, push, err := e.planAggregate(ctx, r, &stepGrid{})
	if err != nil {
		return nil, err
	}

	defer plan.releaseParts()
	defer func() { span.SetAttributes(samplesDecodedAttr(plan)) }()

	ids := plan.ids
	safe := push.safe()

	span.SetAttributes(aggregatePlanAttrs(ids, plan, push)...)

	out := make(map[signal.SeriesID]SeriesAgg, len(ids))

	for i, id := range ids {
		var (
			agg SeriesAgg
			err error
		)

		if safe {
			agg, err = plan.aggViaStats(ctx, id)
		} else {
			agg, err = aggViaDecode(ctx, plan, id)
		}

		if err != nil {
			return nil, err
		}

		if agg.Rows > 0 {
			if e.uses64BitMetricIDs() {
				id = plan.series[i].Hash()
			}
			out[id] = agg
		}
	}

	return out, nil
}

// planAggregate snapshots sources before checking which summaries can answer the query.
// A nil grid denotes a misaligned window. The caller releases the plan on success.
func (e *Engine) planAggregate(ctx context.Context, r fetch.Request, grid *stepGrid) (*enginePlan, pushdownDecision, error) {
	var plan *enginePlan
	if e.cfg.DiskSeries {
		var err error
		plan, err = e.planDiskQuery(ctx, r, true, false, true)
		if err != nil {
			return nil, pushdownDecision{}, err
		}
	} else {
		e.mu.RLock()
		for !e.head.indexSorted() {
			e.mu.RUnlock()
			e.mu.LockState()
			e.head.ensureIndexSorted()
			e.mu.UnlockState()
			e.mu.RLock()
		}

		ids := e.head.resolve(r.Matchers)
		plan = e.planFetch(ids, r)
		e.mu.RUnlock()
	}

	push := pushdownDecision{reason: pushdownGridUnusable}
	if grid != nil {
		push = aggPushdownCheck(plan)
	}
	if push.safe() && e.cfg.DiskSeries && len(plan.ids) != 0 {
		for _, pt := range plan.liveParts {
			if pt.sharedSeries == nil || pt.hasSF || grid.bucketOf(pt.minTime) != grid.bucketOf(pt.maxTime) {
				continue
			}
			if err := plan.selectSharedNumericMetadata(ctx, pt); err != nil {
				plan.releaseParts()
				return nil, pushdownDecision{}, err
			}
		}
	}
	if err := plan.acquireDecodeBudget(ctx, r, colNeed{values: true}); err != nil {
		plan.releaseParts()
		return nil, pushdownDecision{}, err
	}

	return plan, push, nil
}

// BucketAgg is one step-aligned bucket's aggregate for a series: the bucket's start timestamp and
// the count/sum/min/max of the samples that fall in it.
type BucketAgg struct {
	SeriesAgg

	Start int64
}

// AggregateStep returns, per series, the aggregate of each non-empty step-aligned bucket in
// [r.Start, r.End] — the range-vector shape an embedder's `*_over_time` needs. Buckets align to the
// absolute grid (multiples of step), so a range's bucketing is independent of when it runs; the
// returned buckets are sorted ascending by Start. step ≤ 0 collapses to a single whole-range bucket
// (equivalent to [Engine.AggregateRange]).
//
// It reuses the stats sidecar where it still applies: when the plan is pushdown-safe (parts fully
// covered and time-disjoint) and a part falls entirely within one bucket, that bucket folds the
// part's sidecar without decoding. Parts that straddle buckets, or an unsafe plan, decode (and an
// unsafe plan merges first, to dedup by timestamp).
func (e *Engine) AggregateStep(ctx context.Context, r fetch.Request, step int64) (map[signal.SeriesID][]BucketAgg, error) {
	ctx, span := e.startAggregateSpan(ctx, "engine.aggregateStep")
	defer span.End()

	plan, push, err := e.planAggregate(ctx, r, &stepGrid{step: step})
	if err != nil {
		return nil, err
	}

	defer plan.releaseParts()
	defer func() { span.SetAttributes(samplesDecodedAttr(plan)) }()

	ids := plan.ids
	safe := push.safe()

	span.SetAttributes(append(aggregatePlanAttrs(ids, plan, push),
		attribute.Int64("storage.step", step))...)

	out := make(map[signal.SeriesID][]BucketAgg, len(ids))
	grid := newStepGrid(plan, step)

	for i, id := range ids {
		if err := e.bucketSeries(ctx, plan, id, grid, safe); err != nil {
			return nil, err
		}

		if buckets := grid.collect(nil); len(buckets) > 0 {
			if e.uses64BitMetricIDs() {
				id = plan.series[i].Hash()
			}
			out[id] = buckets
		}
	}

	return out, nil
}

// NamedAgg pairs a series' identity with its step buckets — the cluster-facing aggregate result,
// carrying the labels a coordinator re-checks the full matcher set against before unioning shards.
type NamedAgg struct {
	Series  signal.Series
	Buckets []BucketAgg
}

// AggregateStepNamed is [Engine.AggregateStep] returning each series' identity alongside its
// buckets, for the cluster aggregate RPC (a peer pushes the aggregate down and ships identities so
// the coordinator can re-filter and union).
func (e *Engine) AggregateStepNamed(ctx context.Context, r fetch.Request, step int64) ([]NamedAgg, error) {
	ctx, span := e.startAggregateSpan(ctx, "engine.aggregateStepNamed")
	defer span.End()

	plan, push, err := e.planAggregate(ctx, r, &stepGrid{step: step})
	if err != nil {
		return nil, err
	}

	defer plan.releaseParts()
	defer func() { span.SetAttributes(samplesDecodedAttr(plan)) }()

	ids := plan.ids
	safe := push.safe()

	span.SetAttributes(append(aggregatePlanAttrs(ids, plan, push),
		attribute.Int64("storage.step", step))...)

	out := make([]NamedAgg, 0, len(ids))
	grid := newStepGrid(plan, step)

	for i, id := range ids {
		if err := e.bucketSeries(ctx, plan, id, grid, safe); err != nil {
			return nil, err
		}

		buckets := grid.collect(nil)
		if len(buckets) == 0 {
			continue
		}

		out = append(out, NamedAgg{Series: plan.series[i], Buckets: buckets})
	}

	return out, nil
}

// bucketSeries folds id's samples into grid's step-aligned buckets. On a pushdown-safe plan it
// buckets each part independently (sidecar when the part fits one bucket, else decode); otherwise it
// merges first (deduping by timestamp) and buckets the result. The caller drains grid afterwards.
func (e *Engine) bucketSeries(
	ctx context.Context, plan *enginePlan, id signal.SeriesID, grid *stepGrid, safe bool,
) error {
	if !safe {
		m, err := plan.mergeSeries(ctx, id)
		if err != nil {
			return err
		}

		ts, values, sf := m.collect(nil, nil)
		plan.releaseSeriesPins() // samples copied out; recirculate this series' block pins
		plan.noteAmbiguous(ctx, &m)

		for i := range ts {
			grid.addSample(ts[i], values[i], weightAt(sf, i))
		}

		plan.samplesDecoded += len(ts)

		return nil
	}

	for _, p := range plan.liveParts {
		if err := plan.bucketPart(ctx, p, id, grid); err != nil {
			return err
		}
	}

	for _, b := range plan.memBatches(id) {
		if b == nil {
			continue
		}

		for i, ts := range b.Timestamps {
			if ts < plan.start || ts > plan.end || i+1 < len(b.Timestamps) && ts == b.Timestamps[i+1] {
				continue
			}
			grid.addSample(ts, b.Values[i], b.ScaleFactor(i))
		}
	}

	return nil
}

// bucketPart folds one part's contribution of series id into grid: the stats sidecar when the part
// fits a single bucket, else the decoded in-window rows of the series' run.
func (p *enginePlan) bucketPart(ctx context.Context, pt *part, id signal.SeriesID, grid *stepGrid) error {
	// A part wholly inside one bucket contributes entirely to it — fold its sidecar, no decode.
	whole := grid.bucketOf(pt.minTime) == grid.bucketOf(pt.maxTime)
	stat, rng, ok, err := p.aggregateRun(ctx, pt, id, whole)
	if err != nil || !ok {
		return err
	}
	if stat.Rows != 0 {
		grid.mergeStat(pt.minTime, stat)
		return nil
	}
	return p.foldPart(ctx, pt, rng, grid, nil)
}

// Shared summaries already establish SIDX membership. Inline summaries still
// require a run lookup before use. Only the decode path needs the row range.
func (p *enginePlan) aggregateRun(ctx context.Context, pt *part, id signal.SeriesID, whole bool) (SeriesAgg, rowRange, bool, error) {
	if whole && pt.sharedSeries != nil {
		if stat, ok := p.seriesStat(ctx, pt, id); ok {
			return stat, rowRange{}, true, nil
		}
	}
	rng, ok, err := p.lookupRange(ctx, pt, id)
	if err != nil || !ok {
		return SeriesAgg{}, rowRange{}, false, err
	}
	if whole && pt.sharedSeries == nil {
		if stat, ok := p.seriesStat(ctx, pt, id); ok {
			return stat, rng, true, nil
		}
	}
	return SeriesAgg{}, rng, true, nil
}

// bucketStart returns the start of the step-aligned bucket containing ts (floored to a multiple of
// step on the absolute grid, correct for negative timestamps). step ≤ 0 maps everything to bucket 0.
func bucketStart(ts, step int64) int64 {
	if step <= 0 {
		return 0
	}

	r := ts % step
	if r < 0 {
		r += step
	}

	return ts - r
}

// tsSpan is one aggregate source's [lo, hi] timestamp extent.
type tsSpan struct{ lo, hi int64 }

// aggPushdownCheck reports whether the plan's parts can be aggregated from their stats sidecars
// without risking a wrong count/sum: every in-window part must be fully inside [start, end] (else
// its whole-part stats would include out-of-range samples) and every source — each part and each
// in-memory tier — must be pairwise time-disjoint (else a timestamp could appear in two sources and
// be counted twice). When it is not safe, the caller decodes and merges, which dedups by timestamp.
//
// The in-memory tiers are three separate sources, not one: the recent tier holds already-flushed
// samples that a re-append can duplicate into the head, and a merged span would hide that from the
// disjointness test while the raw fetch went on deduping it (issue #471).
//
// The two rejections are reported apart because they call for opposite operator responses: partial
// coverage is a query-window/part-boundary mismatch that compaction into ever larger parts makes
// *worse*, while overlap is a layout property of the store.
func aggPushdownCheck(plan *enginePlan) pushdownDecision {
	spans := make([]tsSpan, 0, len(plan.liveParts)+len(plan.memSources()))
	partial := 0

	for _, p := range plan.liveParts {
		if p.minTime < plan.start || p.maxTime > plan.end {
			partial++ // partially covered: whole-part stats are not range-exact

			continue
		}

		spans = append(spans, tsSpan{p.minTime, p.maxTime})
	}

	if partial > 0 {
		return pushdownDecision{reason: pushdownPartialCoverage, parts: partial}
	}

	spans = planMemSpans(plan, spans)

	slices.SortFunc(spans, func(a, b tsSpan) int { return cmp.Compare(a.lo, b.lo) })

	overlapping := 0

	for i := 1; i < len(spans); i++ {
		if spans[i].lo <= spans[i-1].hi {
			overlapping++ // a timestamp could be duplicated across sources
		}
	}

	if overlapping > 0 {
		return pushdownDecision{reason: pushdownOverlappingParts, parts: overlapping}
	}

	return pushdownDecision{reason: pushdownOK}
}

// planMemSpans appends one span per non-empty in-memory source in [enginePlan.memSources] order.
//
// The recent tier duplicates samples that also live in a part, so giving it a span of its own is
// what makes [aggPushdownCheck] reject a plan holding both: the spans overlap, the fold falls back
// to the deduping merge, and no sample is counted twice.
func planMemSpans(plan *enginePlan, dst []tsSpan) []tsSpan {
	for _, m := range plan.memSources() {
		if lo, hi, ok := batchMapSpan(m); ok {
			dst = append(dst, tsSpan{lo, hi})
		}
	}

	return dst
}

// planMemSpan is the union of [planMemSpans] — the whole in-memory contribution, for sizing the
// step grid (which needs coverage, not disjointness).
func planMemSpan(plan *enginePlan) (lo, hi int64, ok bool) {
	for _, m := range plan.memSources() {
		l, h, has := batchMapSpan(m)
		if !has {
			continue
		}

		if !ok {
			lo, hi, ok = l, h, true

			continue
		}

		lo, hi = min(lo, l), max(hi, h)
	}

	return lo, hi, ok
}

// batchMapSpan returns the [min, max] timestamp across one in-memory source's batches.
func batchMapSpan(m map[signal.SeriesID]*fetch.Batch) (lo, hi int64, ok bool) {
	for _, b := range m {
		for _, ts := range b.Timestamps {
			if !ok {
				lo, hi, ok = ts, ts, true

				continue
			}

			lo, hi = min(lo, ts), max(hi, ts)
		}
	}

	return lo, hi, ok
}

// aggViaStats folds id's aggregate from each covering part's stats sidecar (decoding only a part
// whose sidecar is absent — old or sampled), plus the in-window in-memory samples. Used only
// when [aggPushdownSafe] holds, so every contribution is range-exact and disjoint.
func (p *enginePlan) aggViaStats(ctx context.Context, id signal.SeriesID) (SeriesAgg, error) {
	var agg SeriesAgg

	for _, pt := range p.liveParts {
		stat, rng, ok, err := p.aggregateRun(ctx, pt, id, true)
		if err != nil {
			return SeriesAgg{}, err
		}
		if !ok {
			continue
		}
		if stat.Rows != 0 {
			agg.merge(stat)
			continue
		}
		if err := p.foldPart(ctx, pt, rng, nil, &agg); err != nil {
			return agg, err
		}
	}

	for _, b := range p.memBatches(id) {
		if b == nil {
			continue
		}

		foldBatch(&agg, b, p.start, p.end)
	}

	return agg, nil
}

// aggViaDecode is the exact fallback: it decodes and merges id's samples (deduping by timestamp,
// freshest wins) and folds the result — identical to what a raw fetch would return, aggregated.
func aggViaDecode(ctx context.Context, plan *enginePlan, id signal.SeriesID) (SeriesAgg, error) {
	m, err := plan.mergeSeries(ctx, id)
	if err != nil {
		return SeriesAgg{}, err
	}

	_, values, sf := m.collect(nil, nil)
	plan.releaseSeriesPins() // samples copied out; recirculate this series' block pins
	plan.noteAmbiguous(ctx, &m)

	var agg SeriesAgg
	for i, v := range values {
		agg.addSample(v, weightAt(sf, i))
	}

	plan.samplesDecoded += len(values)

	return agg, nil
}

// samplesDecodedAttr reports the plan's decoded-sample count. It is recorded once on the way out
// rather than as the fold runs: the number is only final when the read is.
func samplesDecodedAttr(plan *enginePlan) attribute.KeyValue {
	return attribute.Int("storage.samples_decoded", plan.samplesDecoded)
}

// foldPart handles a missing summary or a part spanning multiple buckets. A series may cross a
// block boundary, so deduplicate its runs together before letting the reader recycle the blocks.
func (p *enginePlan) foldPart(ctx context.Context, pt *part, rng rowRange, grid *stepGrid, agg *SeriesAgg) error {
	var m sampleMerge
	if err := p.addPartRange(ctx, pt, rng, &m); err != nil {
		return err
	}
	ts, values, sf := m.collect(nil, nil)
	p.releaseSeriesPins()
	p.samplesDecoded += len(ts)
	for i, t := range ts {
		if grid != nil {
			grid.addSample(t, values[i], weightAt(sf, i))
		} else {
			agg.addSample(values[i], weightAt(sf, i))
		}
	}
	return nil
}

// foldBatch folds a fetch batch's values whose timestamp is within [start, end].
func foldBatch(agg *SeriesAgg, b *fetch.Batch, start, end int64) {
	for i, ts := range b.Timestamps {
		if ts < start || ts > end || i+1 < len(b.Timestamps) && ts == b.Timestamps[i+1] {
			continue
		}

		agg.addSample(b.Values[i], b.ScaleFactor(i))
	}
}

// weightAt reads sample i's lossy-sampling weight from a scale-factor column, defaulting to 1 when
// the column is absent (the unsampled case, where it is never materialized).
func weightAt(sf []float64, i int) float64 {
	if sf == nil {
		return 1
	}

	return sf[i]
}

// seriesStat keeps disk-mode aggregate metadata query-local and restricted to selected identities.
func (p *enginePlan) seriesStat(ctx context.Context, pt *part, id signal.SeriesID) (SeriesAgg, bool) {
	if !p.engine.cfg.DiskSeries {
		return pt.seriesStat(ctx, id)
	}
	m, ok := p.diskMetadata[pt][id]
	if !ok || !m.HasStats || pt.hasSF || (pt.sharedSeries == nil && !pt.hasExactInlineStats(ctx)) {
		return SeriesAgg{}, false
	}
	s := m.Stats
	return SeriesAgg{Rows: s.Count, Count: float64(s.Count), Sum: s.Sum, Min: s.Min, Max: s.Max}, true
}
