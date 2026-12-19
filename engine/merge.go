package engine

import (
	"context"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/mergestream"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/timebucket"
	"github.com/oteldb/storage/signal"
)

// Merge compacts every flushed part into a single new part, dropping samples older than
// retainFrom (retention; retainFrom ≤ 0 disables it). It is a no-op when there is nothing
// to gain — fewer than two parts and no retention cutoff. Source parts are deleted from
// the backend after the new part is durably written.
//
// Retention is expressed as an absolute timestamp (unix nanoseconds), derived from tenant policy. For
// downsampling, use [Engine.MergeWith].
func (e *Engine) Merge(ctx context.Context, retainFrom int64) error {
	return e.MergeWith(ctx, MergeOptions{RetainFrom: retainFrom})
}

// MergeWith compacts one bounded group under opts, using the same merge for retention and rollups.
func (e *Engine) MergeWith(ctx context.Context, opts MergeOptions) error {
	_, err := e.MergeStep(ctx, opts)
	return err
}

// MergeStep is [Engine.MergeWith], reporting whether a successful pass compacted or retired parts.
// Retention may change parts even when compaction is deferred.
func (e *Engine) MergeStep(ctx context.Context, opts MergeOptions) (bool, error) {
	samplesChanged, err := e.MergeSamplesStep(ctx, opts)
	if err != nil {
		return false, err
	}
	seriesChanged, err := e.MergeSeriesStep(ctx, opts.Background)
	return samplesChanged || seriesChanged, err
}

// MergeSamplesStep compacts numeric parts without scheduling descriptor compaction.
func (e *Engine) MergeSamplesStep(ctx context.Context, opts MergeOptions) (bool, error) {
	changed, _, err := e.MergeSampleBatch(ctx, opts)
	return changed, err
}

// MergeSampleBatch compacts numeric parts and reports when bounded planning can resume immediately.
func (e *Engine) MergeSampleBatch(ctx context.Context, opts MergeOptions) (changed, retry bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	ctx = obs.WithWritePhase(e.cfg.Obs.Base(obs.WithTenant(ctx, e.cfg.Tenant)), "sample_merge")
	e.recordRetentionRequest(opts.RetainFrom, opts.RetentionBoundBy)
	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "engine.merge",
		trace.WithAttributes(
			attribute.String("storage.prefix", e.cfg.Prefix),
			attribute.Bool("storage.merge.downsample", len(opts.Downsample) > 0),
			attribute.Bool("storage.merge.recompress", opts.Recompress != nil),
		))
	defer span.End()

	e.mergeRunning.Store(true)
	defer e.mergeRunning.Store(false)

	startNs := time.Now()
	log := zctx.From(ctx)
	log.Debug("merge requested",
		zap.String("prefix", e.cfg.Prefix),
		zap.Bool("downsample", len(opts.Downsample) > 0),
		zap.Bool("recompress", opts.Recompress != nil))

	// A fenced engine would do the whole merge, and repair's peer fetches, only for the commit to
	// refuse them.
	if err := e.fence(); err != nil {
		return false, false, err
	}

	// Repair first: a part pulled back from a peer joins this cycle's compaction, and a merge that
	// cannot repair still compacts.
	// Repair commits under the tenure too, so it has to be established before repair runs.
	if err := e.establishTenure(ctx); err != nil {
		return false, false, err
	}

	e.repairWants(ctx)

	res, err := e.merge(ctx, opts)
	if err != nil {
		span.RecordError(err)
		log.Error("merge failed", zap.String("prefix", e.cfg.Prefix), zap.Error(err), zap.Duration("elapsed", time.Since(startNs)))

		return false, false, err
	}

	if res.parts > 0 {
		span.SetAttributes(attribute.Int("storage.merge.parts_in", res.parts),
			attribute.Int64("storage.merge.bytes_out", res.bytesOut))
		if !res.recorded {
			e.cfg.Obs.Merge.Record(ctx, metricSignal, time.Since(startNs), int64(res.parts), res.bytesIn, res.bytesOut)
		}
		// deferred says those parts were dropped by retention, not compacted: the merge that was
		// going to compact the rest could not claim the budget. Without it a retention-only cycle
		// reads as a completed merge with bytes_out=0.
		log.Debug("merged parts",
			zap.Bool("deferred", res.deferred),
			zap.String("prefix", e.cfg.Prefix), zap.Int("parts_in", res.parts),
			zap.Int64("bytes_in", res.bytesIn), zap.Int64("bytes_out", res.bytesOut),
			zap.Bool("downsample", len(opts.Downsample) > 0),
			zap.Bool("recompress", opts.Recompress != nil),
			zap.Duration("took", time.Since(startNs)))
	} else if !res.deferred && !res.retry {
		log.Debug("merge no-op (nothing to compact)", zap.String("prefix", e.cfg.Prefix))
	}

	return res.parts > 0, res.retry, nil
}

// merge compacts a bounded, size-tiered group of the engine's parts per opts and returns the number
// of source parts compacted (0 ⇒ a no-op). It does not re-read the whole part set: [selectMergeParts]
// picks only the parts worth merging this cycle (a same-size tier group plus any part a forced
// rewrite must touch), so a single merge's working set is O(part size), not O(dataset).
func (e *Engine) merge(ctx context.Context, opts MergeOptions) (mergeResult, error) {
	opts = e.retentionOptions(opts)
	unlock := e.lockMerge()
	defer unlock()
	defer func() { e.mergeNames = nil }()

	// The tenure the inputs were chosen under: a merge that outlives it commits nothing.
	stamp := e.term()

	// Plan (under lock): snapshot the source parts (immutable backing). Output part ids are minted one
	// at a time, as the parts are written.
	e.mu.Lock()

	if err := e.prepareMergeSnapshotLocked(ctx); err != nil {
		e.mu.Unlock()

		return mergeResult{}, err
	}

	if e.mergeNames != nil {
		e.mergeNames.allowRawOverlap = e.cfg.RelaxRawMergeDuplicateOrder && rawBackgroundMerge(opts)
	}
	src, releaseSources, err := e.pinMergeSourcesLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return mergeResult{}, err
	}
	defer releaseSources()
	adopted := append(slices.Collect(maps.Values(e.foreignParts)), e.unopenedLayoutsLocked()...)
	e.mu.Unlock()

	capBytes := e.mergeCapBytes(ctx)
	e.lastMergeCap.Store(capBytes)

	// Retention first, and without decoding: a part every one of whose samples is older than the
	// cutoff is dropped whole rather than rewritten into nothing.
	src, dropped, err := e.dropExpired(ctx, src, opts)
	if err != nil {
		return mergeResult{}, err
	}

	readable := append(slices.Clone(src), adopted...)

	cohorts := mergeCohorts(src, readable)
	e.warnMergeCohorts(ctx, len(cohorts))

	allowance := e.mergeMemoryBudgetBytes()
	turn := e.cohortTurn.Add(1) - 1
	idle := e.mergeIdle(opts)
	pass := e.pressureSearchPass(&e.pressureSearch, src, readable, opts, capBytes, stamp, idle >= mergeIdleRounds)
	selection, err := e.selectMergeInputs(ctx, cohorts, readable, opts, capBytes, idle, turn, allowance, nil, nil, pass)
	if err != nil {
		e.mergeDeferred.Store(false)
		return mergeResult{parts: dropped}, err
	}
	if selection.retrySearch {
		e.recordMergePlan(ctx, selection.plan, "search_paused")
		e.mergeDeferred.Store(false)
		return mergeResult{parts: dropped, retry: true}, nil
	}
	selected := selection.parts
	e.recordMergePlan(ctx, selection.plan, "selected")

	if len(selected) == 0 {
		e.recordEmptyMerge(ctx, src, capBytes, dropped)
		return mergeResult{parts: dropped}, nil
	}

	if deferred, err := e.admitPressureMerge(ctx, selected, opts.Background); deferred {
		retry := e.noteSizeLimitedPressureMerge(ctx, cohorts, src, readable, opts, capBytes, turn, allowance, stamp)
		if retry {
			e.recordMergePlan(ctx, selection.plan, "waiver_retry")
		}
		return mergeResult{deferred: true, parts: dropped, retry: retry}, err
	}

	limit, allowance := e.mergeParallelShare(ctx, opts, selection, allowance)
	selection.allowance, selection.plan.AllowanceBytes = allowance, allowance
	// Past here the merge decodes and buffers, so this is where its memory allowance must be one it
	// actually holds rather than one it assumed.
	release, admitted, err := e.admitMergeBytes(ctx, opts.Background, allowance)
	if err != nil {
		e.mergeDeferred.Store(false)

		return mergeResult{}, err
	}

	// A background merge may still make progress while a flush owns pool space.
	if !admitted && opts.Background && allowance < math.MaxInt64 && allowance >= 128<<20 &&
		backend.StreamsWrites(e.cfg.Backend) {
		var smaller boundedMergeSelection
		var deferred bool
		smaller, release, deferred, err = e.trySmallerMerge(ctx, cohorts, readable, opts, capBytes, turn, allowance/2)
		if err != nil || deferred {
			return mergeResult{deferred: deferred, parts: dropped}, err
		}
		if release != nil {
			selection, admitted = smaller, true
			limit = 1
		}
	}
	if !admitted {
		e.recordMergePlan(ctx, selection.plan, "pool_busy")
		// Remembered so the facade can order this engine first next cycle. Without it the task
		// order — by head bytes, which the highest-ingest engines keep winning — would hand the
		// budget to the same engines every cycle and a quiet tenant's part count would grow without
		// bound.
		e.mergeDeferred.Store(true)
		e.cfg.Obs.Merge.Deferred(ctx, metricSignal)
		zctx.From(ctx).Debug("merge deferred; the process merge budget is fully committed",
			zap.String("prefix", e.cfg.Prefix), zap.Int("selected", len(selected)))
		e.reclaimRetired(ctx)

		return mergeResult{deferred: true, parts: dropped}, nil
	}

	e.mergeDeferred.Store(false)

	defer func() {
		if release != nil {
			release()
		}
	}()

	selection, err = e.prepareMergeWatermarks(ctx, cohorts, readable, opts, capBytes, e.mergeIdle(opts), turn, selection)
	if err != nil {
		return mergeResult{parts: dropped}, err
	}
	selected = selection.parts
	if e.shouldHoldSmallMerge(opts, selected, src, selection.capBytes) {
		e.recordMergePlan(ctx, selection.plan, "timing_hold")
		return mergeResult{parts: dropped}, nil
	}
	e.recordMergePlan(ctx, selection.plan, "admitted")
	opts.Downsample = selection.tiers
	capBytes = selection.capBytes
	if len(selection.conflicting) > 0 && e.conflictWarned.CompareAndSwap(false, true) {
		zctx.From(ctx).Warn("downsample tier not applied: its interval does not nest with, or its aggregation "+
			"differs from, a tier a part already records",
			zap.String("prefix", e.cfg.Prefix), zap.Int64("interval", selection.conflicting[0].Interval),
			zap.Stringer("agg", selection.conflicting[0].Agg))
	}

	// Only now: a merge that selected a run but could not get the memory to run it has not broken
	// the fixed point, and zeroing the counter here would make the idle waiver climb from scratch
	// every cycle — the engine could never escape.
	e.idleMerges.Store(0)

	start := minInt64
	if opts.RetainFrom > 0 {
		start = opts.RetainFrom
	}
	first := numericMergeJob{selection: selection, release: release, opts: opts}
	jobs := e.numericMergeJobs(ctx, first, src, readable, capBytes, turn, limit)
	release = nil // The coordinator owns all grants once the batch is planned.
	return e.runNumericMergeJobs(ctx, jobs, readable, stamp, start, dropped)
}

func (e *Engine) recordEmptyMerge(ctx context.Context, src []*part, capBytes int64, dropped int) {
	if dropped == 0 {
		idle := int(e.idleMerges.Add(1))

		// A no-op is indistinguishable from a healthy engine without the shape of what it looked
		// at: 59 parts sat uncompacted for hours logging only "nothing to compact". These are the
		// exact inputs to that decision.
		sealedN, eligible, bestM := mergeShape(src, capBytes)
		zctx.From(ctx).Debug("merge selected nothing",
			zap.String("prefix", e.cfg.Prefix), zap.Int("parts", len(src)),
			zap.Int("sealed", sealedN), zap.Int64("cap_bytes", capBytes),
			zap.Int("eligible", eligible), zap.Float64("best_multiplier", bestM),
			zap.Float64("min_multiplier", minMergeMultiplier),
			zap.Int("idle_rounds", idle), zap.Int("waive_after", mergeIdleRounds))
	}

	e.mergeDeferred.Store(false)
	e.reclaimRetired(ctx)
}

func (e *Engine) buildMergeOutputs(
	ctx context.Context, selected []*part, start, capBytes int64, plan rollupPlan, opts MergeOptions, inputBytes, allowance int64,
) ([]*part, error) {
	defer e.cfg.Obs.Merge.BuildStarted(ctx, metricSignal)()
	if e.wholeMergeRewrite(selected, start, plan.tiers) {
		single, err := e.compactParts(ctx, selected, start, plan.tiers)
		if err != nil {
			return nil, err
		}

		// A rollup can land before the part's day. Use the stream's day partitioning in that case.
		if lo, hi := colsTimeRange(single); timebucket.Fits(lo, hi, timebucket.Top()) {
			return e.writeColumns(ctx, single, rowCapFor(selected[0], capBytes), opts, plan.marker)
		}
	}

	return e.compactStreamWithInputs(ctx, selected, start, capBytes, plan, opts, inputBytes, allowance)
}

func (e *Engine) wholeMergeRewrite(parts []*part, start int64, tiers []DownsampleTier) bool {
	return len(parts) == 1 && !e.cfg.DiskSeries && !splitsOutput(parts, start) &&
		(mergeMaximumSeriesRows(parts[0]) <= mergeSmallSeries || !windowedMergeInputs(parts, tiers))
}

// trySmallerMerge replans before admitting the reduced allowance.
func (e *Engine) trySmallerMerge(ctx context.Context, cohorts []mergeCohort, readable []*part,
	opts MergeOptions, capBytes int64, turn uint64, allowance int64,
) (boundedMergeSelection, func(), bool, error) {
	selection, err := e.selectBoundedMergeWithAllowance(ctx, cohorts, readable, opts, capBytes, e.mergeIdle(opts), turn, allowance)
	if errors.Is(err, errMergeInputMemory) {
		return boundedMergeSelection{}, nil, false, nil
	}
	if err != nil || len(selection.parts) == 0 {
		return boundedMergeSelection{}, nil, false, err
	}
	if deferred, err := e.admitPressureMerge(ctx, selection.parts, true); deferred {
		return boundedMergeSelection{}, nil, true, err
	}
	release, admitted, err := e.admitMergeBytes(ctx, true, allowance)
	if err != nil || !admitted {
		return boundedMergeSelection{}, nil, false, err
	}
	return selection, release, false, nil
}

// errRollupConflict aborts a merge whose commit would put a layout in the index that does not nest
// with one already there.
var errRollupConflict = errors.New("a rival writer committed a part recording a downsample layout that does not nest with this merge's")

// rollupGuard is the check a merge's commit runs after each rebase onto a rival writer's index: a
// part the rival committed that the merge's planning never saw, and whose recorded layout does not
// nest with the output's ([tiersNest]: another Agg, or a grid that does not nest), means the commit
// would leave the index holding layouts no later merge can combine. The merge is dropped and the next
// one replans with that part. A merge whose output records no tier cannot introduce a conflict. The
// layout comes from the adopted entry when its part does not open ([Engine.foreignLayoutLocked]), so
// a rival part this node cannot read still constrains the commit. Called with e.mu held.
func rollupGuard(readable []*part, marker *block.Rollup, e *Engine) func() error {
	out, _ := appliedRollup(marker)
	if !activeTiers(out) {
		return nil
	}

	planned := make(map[string][]DownsampleTier, len(readable))
	for _, p := range readable {
		planned[p.prefix] = p.rollup
	}

	incompatible := func(prefix string, current []DownsampleTier) bool {
		previous, known := planned[prefix]
		return (!known || !slices.Equal(previous, current)) && !layoutsNest(out, current)
	}
	return func() error {
		for _, p := range e.parts {
			if incompatible(p.prefix, p.rollup) {
				return errRollupConflict
			}
		}
		for i := range e.foreign {
			ent := &e.foreign[i]
			if incompatible(ent.Prefix, e.foreignLayoutLocked(ent)) {
				return errRollupConflict
			}
		}
		return nil
	}
}

// mergeResult is what one merge moved: the source parts it compacted (including those retention
// dropped whole) and the bytes it read and wrote. bytesOut over bytesIn is the merge's write
// amplification, which no part count shows.
type mergeResult struct {
	parts             int
	bytesIn, bytesOut int64
	// deferred reports that a run was selected but the process merge budget had nothing to give it,
	// so nothing was compacted. It is not an error: the next cycle retries.
	deferred bool
	recorded bool
	retry    bool
}

// partsBytes sums the on-disk (encoded) size of ps. The record engine's namesake sums decoded bytes.
func partsBytes(ps []*part) int64 {
	var n int64
	for _, p := range ps {
		n += p.sizeBytes()
	}

	return n
}

// dropExpired retires every part retention has emptied — one whose newest sample is already older
// than the cutoff, so not a single row would survive a rewrite — and returns the parts that remain
// plus the number dropped. Retention on such a part is a manifest edit, not a decode: the merge
// path would otherwise read it whole, re-encode nothing, and write an empty result. It is also what
// makes retention cost O(1) in the expired data rather than O(bytes), the property every reference
// system relies on (Prometheus deletes whole blocks, VictoriaMetrics whole partitions).
//
// The drop is published like any merge — copy-on-write swap, index commit, then retire — so a
// failed commit rolls back and the parts stay live. src is the caller's snapshot; e.parts is
// re-read under the lock, so a part a concurrent flush added is preserved.
func (e *Engine) dropExpired(ctx context.Context, src []*part, opts MergeOptions) ([]*part, int, error) {
	if opts.RetainFrom <= 0 {
		return src, 0, nil
	}

	var expired []*part

	for _, p := range src {
		if p.maxTime < opts.RetainFrom {
			expired = append(expired, p)
		}
	}

	if len(expired) == 0 {
		return src, 0, nil
	}

	removed := make(map[string]struct{}, len(expired))
	for _, p := range expired {
		removed[p.prefix] = struct{}{}
	}

	e.mu.Lock()
	var actual []*part
	for _, p := range e.parts {
		if _, drop := removed[p.prefix]; drop {
			actual = append(actual, p)
		}
	}
	next := replaceParts(e.parts, removed)

	if err := e.commitIndexLocked(ctx, next, e.flushedEpoch, e.term(), nil); err != nil {
		e.mu.Unlock()

		return nil, 0, err
	}

	e.parts = next
	e.retireLocked(expired)
	// Every sample these parts held is gone, so the identities naming them may be dead — the same
	// reasoning as a merge that drops rows, and the identity prune has something to find.
	e.identityDirty = true
	e.mu.Unlock()
	e.cfg.Obs.Retention.Dropped(ctx, metricSignal, int64(len(actual)), partsBytes(actual))

	remaining := make([]*part, 0, len(src)-len(expired))

	for _, p := range src {
		if _, drop := removed[p.prefix]; !drop {
			remaining = append(remaining, p)
		}
	}

	zctx.From(ctx).Debug("dropped expired parts",
		zap.String("prefix", e.cfg.Prefix), zap.Int("parts", len(expired)),
		zap.Int64("retain_from", opts.RetainFrom))

	return remaining, len(expired), nil
}

// writeColumns splits cols into one or more output parts, each kept under capRows (a single part
// when capRows ≤ 0), writes each, and reads it back. Used for the single-part merge path; the
// multi-part path streams (see compactStream). Returns nil when cols is empty (e.g. retention
// dropped every sample).
func (e *Engine) writeColumns(
	ctx context.Context, cols *flushColumns, capRows int, opts MergeOptions, rollup *block.Rollup,
) ([]*part, error) {
	if len(cols.ts) == 0 {
		return nil, nil
	}

	ranges := chunkRanges(len(cols.ts), capRows)
	newParts := make([]*part, 0, len(ranges))
	completed := false
	defer func() {
		if !completed {
			closePartReaders(newParts)
		}
	}()

	for _, rg := range ranges {
		sub := cols.slice(rg[0], rg[1])

		p, err := e.writeMergedPart(ctx, sub, opts, rollup)
		if err != nil {
			return nil, err
		}

		newParts = append(newParts, p)
	}

	completed = true
	return newParts, nil
}

// writeMergedPart writes cols as an output part with the compression its size and age select
// ([mergeProfile]) and the precision its own newest sample selects, reads it back, and stamps its
// time bounds. It records rollup as the part's downsampling layout (nil: unknown).
func (e *Engine) writeMergedPart(
	ctx context.Context, cols *flushColumns, opts MergeOptions, rollup *block.Rollup,
) (*part, error) {
	minT, maxT := colsTimeRange(cols)
	precision := pickPrecision(opts.Precision, maxT)
	if e.cfg.MetricSeriesChunks || e.cfg.MetricFloatGroups && (precision == 0 || precision >= 64) {
		return e.writeGroupedColumns(ctx, cols, mergeProfile(opts.Recompress, maxT, len(cols.ts)), precision, rollup)
	}
	prefix, err := e.newMergePartPrefix()
	if err != nil {
		return nil, err
	}
	// The merged part's identities come from the resident index, which spans every live series —
	// snapshotted here (a brief read lock, off the flush path) because the write itself is off-lock.
	idents := e.identitiesForColumn(cols.series)

	if err := writePart(ctx, e.cfg.Backend, prefix, cols, idents,
		mergeProfile(opts.Recompress, maxT, len(cols.ts)), pickPrecision(opts.Precision, maxT),
		e.cfg.AggregateStats, e.cfg.MetricBlockRows, e.tsCodec, rollup); err != nil {
		return nil, err
	}

	p, err := e.openPart(ctx, prefix)
	if err != nil {
		return nil, err
	}

	p.minTime, p.maxTime = minT, maxT

	return p, nil
}

// compactParts merges each source part's samples per series (within [start, maxInt64], so
// retention is applied), then downsamples the survivors per tiers, returning the combined
// columns sorted by (series, ts). The returned columns are empty when no sample survives. It reads
// the parts off the engine lock; src is the immutable snapshot the caller planned over.
func (e *Engine) compactParts(ctx context.Context, src []*part, start int64, tiers []DownsampleTier) (*flushColumns, error) {
	var keys seriesMerge
	if err := keys.init(ctx, src); err != nil {
		return nil, err
	}

	cols := &flushColumns{}

	// Decode each source part once and reuse across all its series (compaction reads every
	// series of every part), instead of re-decoding the whole part per series.
	decoded := make(partDecodeCache, len(src))
	var scratch rollupScratch
	var m sampleMerge

	for keys.Next() {
		id := keys.Key()
		m.reset()

		// Oldest → newest part, so a later part's value wins on a duplicate timestamp.
		for i, p := range src {
			rng := keys.ranges[i]
			if rng.start == rng.end {
				continue
			}

			d, err := decoded.get(ctx, p, decodePart)
			if err != nil {
				return nil, err
			}

			d.mergeSeriesInto(rng, &m, p.rollup, start, maxInt64)
		}

		srcCovered, err := sourceCovered(ctx, src, id)
		if err != nil {
			return nil, err
		}

		ts, values, sf, covered := scratch.roll(&m, tiers)

		u := idToU128(id)
		for i := range ts {
			w := float64(1)
			if sf != nil {
				w = sf[i]
			}

			cols.appendRow(u, ts[i], values[i], w)

			c := ts[i]
			if covered != nil {
				c = covered[i]
			}

			if i == len(ts)-1 {
				c = max(c, srcCovered)
			}

			cols.noteCovered(c)
		}
	}

	return cols, nil
}

// sourceCovered is the newest timestamp any source part covers for series id (minInt64 when none
// holds it). A rolled source may cover past its newest stored sample, so the merge output's
// watermark takes it rather than re-deriving coverage from the timestamps alone.
func sourceCovered(ctx context.Context, src []*part, id signal.SeriesID) (int64, error) {
	covered := minInt64

	for _, p := range src {
		t, ok, err := p.mergeSeriesWatermark(ctx, id)
		if err != nil {
			return 0, err
		}

		if ok {
			covered = max(covered, t)
		}
	}

	return covered, nil
}

// rolledSeries is one series' merge output, cut into per-day runs by the streamed merge.
type rolledSeries struct {
	ts         []int64
	values, sf []float64
	// covered is each row's newest source timestamp (nil ⇒ ts); srcCovered what the source parts
	// recorded for the series.
	covered    []int64
	srcCovered int64
}

// run returns rows [lo, hi) and the watermark they record. The last run also takes srcCovered, so
// the series' watermark across the output never falls below what its sources claimed.
func (s *rolledSeries) run(lo, hi int) (ts []int64, values, sf []float64, watermark int64) {
	if s.sf != nil {
		sf = s.sf[lo:hi]
	}

	covered := s.ts[lo:hi]
	if s.covered != nil {
		covered = s.covered[lo:hi]
	}

	watermark = minInt64
	if hi == len(s.ts) {
		watermark = s.srcCovered
	}

	for _, t := range covered {
		watermark = max(watermark, t)
	}

	return s.ts[lo:hi], s.values[lo:hi], sf, watermark
}

// mergeResidentObserver, when non-nil, receives after each streamed merge the most its open writers
// held together, the most one run added, and the resident limit. Test seam only.
var mergeResidentObserver func(peak, run, limit int64)

// compactStream merges several source parts from start on (retention), streaming both sides so
// neither the whole merged dataset nor a whole output part is ever materialized: each source is read
// through a forward [partStream] decoding one series range at a time, and each merged series is
// handed straight to a [partStreamWriter]. The merge therefore holds O(parts × (columns × read
// window + one series range)) + the open writers' state. capBytes ≤ 0 writes one part per day.
//
// Series are visited in (series, ts) order; within a series the parts are visited oldest→newest so
// a later part's value wins a duplicate timestamp, then the result is downsampled per plan. Its
// samples are then routed by their own, post-downsampling timestamp to a writer per day
// ([timebucket.Router]), so every output part fits a ladder level in one pass over the sources: a
// straddler's days, and a rollup whose bucket starts on the day before its samples, each land in
// their own part. Every output part records plan's marker.
func (e *Engine) compactStream(
	ctx context.Context, src []*part, capBytes int64, plan rollupPlan, opts MergeOptions,
) ([]*part, error) {
	return e.compactStreamWithInputs(ctx, src, minInt64, capBytes, plan, opts, 0, e.mergeBudget(capBytes).ResidentBytes)
}

func (e *Engine) compactStreamWithInputs(
	ctx context.Context, src []*part, start, capBytes int64, plan rollupPlan, opts MergeOptions, inputBytes, allowance int64,
) ([]*part, error) {
	var keys seriesMerge
	if err := keys.init(ctx, src); err != nil {
		return nil, err
	}

	// One forward cursor per source part; one reusable per-part destination per series range.
	streams, metadata, err := e.openMetricMergeStreams(ctx, src)
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, stream := range streams {
			stream.close()
		}
	}()

	scratch := make([]rangeBuf, len(src))
	comp, precision, withSF := mergeEncoding(src, capBytes, opts, plan.tiers)
	coders := newMetricMergeCoders(src, comp)
	writerOptions := coders.options(rawMergeFloatGroupRows(src, opts.Recompress))
	budget := mergestream.Budget{DiskBytes: capBytes, ResidentBytes: allowance}
	held := buildbudget.Add(buildbudget.Add(inputBytes, coders.workspace()), mergeRangeBatchBytes(len(src)))
	if e.cfg.MetricSeriesChunks {
		held = buildbudget.Add(held, granulePlanBytes(len(src)))
	}

	postingSources := diskMergeIndexes(metadata)

	var newParts []*part
	completed := false
	defer func() {
		if !completed {
			closePartReaders(newParts)
		}
	}()
	var buildScratch block.StreamBuildScratch
	var closedBloomBytes int64
	seriesReservation := newMergeSeriesReservation(src, allowance, held)
	indexOnly := e.primaryMergeIndexFits(src)

	router := timebucket.Router[*partStreamWriter]{
		Open: func(int64) (*partStreamWriter, error) {
			w, err := newMergePartStreamWriter(ctx, e, comp, precision, withSF, e.cfg.AggregateStats, plan.marker, indexOnly, writerOptions...)
			if err != nil {
				return nil, err
			}
			w.mergeFinish = &mergeFinishBudget{}
			w.buildScratch = &buildScratch
			w.initMergePostings(ctx, postingSources)
			return w, seriesReservation.reserve(w)
		},
		Finish: func(w *partStreamWriter) error {
			p, err := w.finish(ctx)
			if err != nil {
				return err
			}

			newParts = append(newParts, p)
			closedBloomBytes = buildbudget.Add(closedBloomBytes, p.idBloom.Load().sizeBytes())

			return nil
		},
		Resident: func(w *partStreamWriter) int64 { return w.mergeResident },
		Held: func() int64 {
			return buildbudget.Add(buildbudget.Add(held, buildScratch.SizeBytes()), closedBloomBytes)
		},
		MaxOpen:       timebucket.MaxOpenWriters,
		ResidentLimit: budget.ResidentBytes,
	}

	// A part under way holds column objects the backend has not published yet; leaving on any path
	// but Close must release them rather than strand them.
	defer router.Drop((*partStreamWriter).abort)

	var identities mergeIdentityBatch
	var output rollupScratch
	var m sampleMerge
	var item mergeIdentityItem
	encoded := e.newEncodedMergePlan(precision, withSF, plan.tiers)
	var windows mergeSeriesWindows
	windowed := windowedMergeInputs(src, plan.tiers)
	// Check encoded bytes for disk capacity and resident bytes for per-series sidecars.
	// Every successful append reaches this before the router checks growth and shedding.
	reached := func(w *partStreamWriter) bool {
		w.mergeResident = w.mergeResidentBytes()
		return budget.Reached(w.encodedBytes(), buildbudget.Add(held, w.mergeResident))
	}
	for {
		ok, err := item.next(ctx, e, &keys, &identities, src, metadata)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		handled, err := item.tryStreamSamples(ctx, &encoded, &windows, streams, &router, start, windowed, plan.tiers, reached)
		if err != nil {
			return nil, err
		}
		if handled {
			continue
		}
		if err := item.collectSamples(&m, src, streams, scratch, start); err != nil {
			return nil, err
		}

		rs := rolledSeries{srcCovered: item.covered}
		rs.ts, rs.values, rs.sf, rs.covered = output.roll(&m, plan.tiers)

		err = timebucket.Runs(rs.ts, func(lo, hi int) error {
			ts, values, sf, watermark := rs.run(lo, hi)
			return item.routeSamples(&router, ts, values, sf, watermark, len(rs.ts) == 1, reached)
		})
		if err != nil {
			return nil, err
		}
	}

	if err := router.Close(); err != nil {
		return nil, err
	}

	if mergeResidentObserver != nil {
		peak, run := router.Peak()
		mergeResidentObserver(peak, run, budget.ResidentBytes)
	}

	completed = true
	return newParts, nil
}

func (e *Engine) primaryMergeIndexFits(inputs []*part) bool {
	if !e.cfg.DiskSeries || !e.cfg.SeparateSeries {
		return false
	}
	// Required SIDX entries store row offsets in four bytes. Larger jobs can use legacy
	// outputs even when the compactor ultimately splits them below this bound.
	var rows uint64
	for _, p := range inputs {
		rows += uint64(p.rows())
		if rows > math.MaxUint32 {
			return false
		}
	}
	return true
}

func (item *mergeIdentityItem) tryStreamSamples(
	ctx context.Context, encoded *encodedMergePlan, windows *mergeSeriesWindows, streams []*partStream,
	router *timebucket.Router[*partStreamWriter], start int64, windowed bool, tiers []DownsampleTier, reached func(*partStreamWriter) bool,
) (bool, error) {
	if windowed && encoded.enabled && item.shortMergeFragments() {
		return false, nil
	}
	copied, err := encoded.copySeries(item, streams, router, start, reached)
	if err != nil || copied {
		return copied, err
	}
	lo, hi := item.sourceRange()
	if !windowed || !largeMergeSeries(item.ranges[lo:hi]) {
		return false, nil
	}
	emit := func(ts []int64, values, sf []float64, covered int64) error {
		return item.routeSamples(router, ts, values, sf, covered, false, reached)
	}
	return true, windows.merge(ctx, streams, item.ranges, start, item.covered, tiers, emit)
}

func (item *mergeIdentityItem) collectSamples(
	m *sampleMerge, src []*part, streams []*partStream, scratch []rangeBuf, start int64,
) error {
	lo, hi := item.sourceRange()
	return mergeStreamedSeries(m, src[lo:hi], streams[lo:hi], scratch[lo:hi], item.ranges[lo:hi], start)
}

func (item *mergeIdentityItem) sourceRange() (int, int) {
	if len(item.positions) == 1 {
		i := item.positions[0].Source
		return i, i + 1
	}
	return 0, len(item.ranges)
}

func (item *mergeIdentityItem) routeSamples(
	router *timebucket.Router[*partStreamWriter], ts []int64, values, sf []float64, covered int64, singleton bool,
	reached func(*partStreamWriter) bool,
) error {
	return router.Append(ts[0], func(w *partStreamWriter) (bool, error) {
		if err := item.appendTo(w, ts, values, sf, covered, singleton); err != nil {
			return false, err
		}
		return reached(w), nil
	})
}

// mergeEncoding fixes what a streamed merge's output parts are encoded under. The decisions must be
// settled before the first row is encoded, so they come from the source parts rather than from each
// output part's own contents the way [Engine.writeMergedPart] takes them:
//
//   - Compression and precision key off the group's newest sample. Splitting a (series, ts)-sorted
//     stream by size divides it by *series*, not by time, so every output part spans essentially the
//     group's whole range anyway. Where it differs — a part made only of series that stopped
//     reporting early — the group's maxTime is the newer, so the part is treated as hotter: more
//     precision and a cheaper level than it needs, never less. The next merge sees that part's own
//     stamped maxTime, so the estimate is self-correcting rather than sticky.
//   - The compression ladder is a step function of row count, estimated from the source rows scaled
//     by the share of the group's bytes one output part will hold.
//   - The weight column is declared if any source carries one or an Avg tier, applied or recorded,
//     can emit one (an Avg representative carries its bucket's population as its weight, and two
//     unweighted one-sample Avg representatives of one bucket combine into weight 2). Otherwise it
//     cannot appear: every collected weight is 1, and downsample returns a nil weight vector when
//     every output weight is 1. If they all turn out to be 1 anyway, the column is dropped at finish.
func mergeEncoding(src []*part, capBytes int64, opts MergeOptions, tiers []DownsampleTier) (compressProfile, uint8, bool) {
	var (
		maxT     = minInt64
		rows     int
		srcBytes int64
		withSF   bool
	)

	sparseShared := len(src) > 1
	for _, p := range src {
		maxT = max(maxT, p.maxTime)
		rows += p.rows()
		srcBytes += p.sizeBytes()
		withSF = withSF || p.hasSF || hasAvgTier(p.rollup)
		sparseShared = sparseShared && p.sharedSeries != nil && p.rows() == p.index.seriesCount()
	}

	withSF = withSF || hasAvgTier(tiers)

	if capBytes > 0 && srcBytes > capBytes {
		rows = int(int64(rows) * capBytes / srcBytes)
	}

	return sampleMergeProfile(opts.Recompress, maxT, rows, sparseShared), pickPrecision(opts.Precision, maxT), withSF
}

func hasAvgTier(tiers []DownsampleTier) bool {
	return slices.ContainsFunc(tiers, func(t DownsampleTier) bool { return t.Interval > 0 && t.Agg == signal.AggAvg })
}

// rowCapFor converts the byte cap into a row cap for the whole-column rewrite path, which holds
// decoded columns and so can only split by row. The part being rewritten is the best available
// estimate of how its own rewrite will compress.
func rowCapFor(p *part, capBytes int64) int {
	if capBytes <= 0 {
		return 0
	}

	size, rows := p.sizeBytes(), p.rows()
	if size <= 0 || rows <= 0 {
		return 0
	}

	return max(int(capBytes*int64(rows)/size), 1)
}

// mergeStreamedSeries gathers one series' samples across the source parts (oldest → newest, so a
// later part's value wins on a duplicate timestamp), each read through its forward stream cursor.
func mergeStreamedSeries(
	m *sampleMerge, src []*part, streams []*partStream, scratch []rangeBuf,
	ranges []rowRange, start int64,
) error {
	m.reset()

	for i, rng := range ranges {
		if rng.start == rng.end {
			continue
		}

		ts, vals, sf, err := streams[i].decodeRange(rng, &scratch[i])
		if err != nil {
			return err
		}

		m.add(ts, vals, sf, src[i].rollup, start, maxInt64)
	}

	return nil
}

// Close flushes any buffered samples to a part and closes the WAL. It does not stop a background
// loop — the owner ([storage.Storage]) does that before calling Close.
func (e *Engine) Close(ctx context.Context) (retErr error) {
	if err := e.stopPressurePipeline(ctx, false); err != nil {
		return err
	}
	ctx = obs.WithShutdown(ctx)
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", "metric"))
	done := obs.ShutdownPhase(ctx, log, "engine_close")
	defer func() { done(retErr) }()
	flushDone := obs.ShutdownPhase(ctx, log, "final_flush")
	// A clustered engine without the shard's claim leaves its head to the WAL, for the next start
	// to replay, rather than failing to close. A flush that failed otherwise still closes the WAL:
	// its segments hold the head for the next start either way.
	_, _, flushErr := e.flush(ctx)
	if errors.Is(flushErr, bucketindex.ErrSuperseded) {
		flushErr = nil
	}
	flushDone(flushErr)

	waitDone := obs.ShutdownPhase(ctx, log, "close_flush_lock")
	e.flushMu.Lock()
	waitDone(nil)
	defer e.flushMu.Unlock()
	waitDone = obs.ShutdownPhase(ctx, log, "close_state_lock")
	e.mu.Lock()
	waitDone(nil)
	defer e.mu.Unlock()
	defer func() {
		readersDone := obs.ShutdownPhase(ctx, log, "release_part_readers")
		e.closePartReadersLocked()
		e.seriesTable.release()
		e.seriesTable = nil
		e.verifiedIdentities.clear()
		e.assignedBindings.close()
		e.replicaBindings = nil
		readersDone(nil)
	}()

	if e.cfg.WAL != nil {
		walDone := obs.ShutdownPhase(ctx, log, "wal_close")
		err := e.mu.WithReaders(e.cfg.WAL.Close)
		walDone(err)
		if err != nil && flushErr == nil {
			return err
		}
	}

	return flushErr
}

// CloseWAL releases WAL and part-reader ownership without flushing or checkpointing.
// WAL segments remain for replay; active fetches keep their readers until release.
func (e *Engine) CloseWAL() error {
	if err := e.stopPressurePipeline(context.Background(), true); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	defer func() {
		e.closePartReadersLocked()
		e.seriesTable.release()
		e.seriesTable = nil
		e.verifiedIdentities.clear()
		e.assignedBindings.close()
		e.replicaBindings = nil
	}()

	if e.cfg.WAL != nil {
		return e.mu.WithReaders(e.cfg.WAL.Close)
	}

	return nil
}

// SyncWAL fsyncs the engine's WAL, if any (the background WALSyncInterval path). No-op without a WAL.
func (e *Engine) SyncWAL() error {
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()

	if e.cfg.WAL != nil {
		return e.mu.WithReaders(e.cfg.WAL.Sync)
	}

	return nil
}

func (e *Engine) warnMergeCohorts(ctx context.Context, cohorts int) {
	if cohorts > 1 && e.cohortsWarned.CompareAndSwap(false, true) {
		zctx.From(ctx).Warn("parts record downsample layouts that do not nest; each set merges only with its own",
			zap.String("prefix", e.cfg.Prefix), zap.Int("cohorts", cohorts))
	}
}
