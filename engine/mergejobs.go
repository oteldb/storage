package engine

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/diskguard"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/mergeplan"
	"github.com/oteldb/storage/internal/timebucket"
	"github.com/oteldb/storage/signal"
)

type numericMergeJob struct {
	selection boundedMergeSelection
	release   func()
	opts      MergeOptions

	started time.Time
	layout  rollupPlan
	out     []*part
	err     error
}

// mergeParallelShare keeps the selected fan-in and reduces its grant only if it can still fit.
func (e *Engine) mergeParallelShare(ctx context.Context, opts MergeOptions, selection boundedMergeSelection, allowance int64) (int, int64) {
	if opts.Parallelism < 2 {
		return 1, allowance
	}
	var reason string
	switch {
	case !rawBackgroundMerge(opts):
		reason = "parallel_policy"
	case e.cfg.MergeAdmission == nil || e.cfg.FlushAdmission == nil ||
		!backend.IsNodeLocal(e.cfg.Backend) || !backend.StreamsWrites(e.cfg.Backend) || allowance == math.MaxInt64:
		reason = "parallel_capability"
	case !parallelNumericGroup(selection):
		reason = "parallel_first_group"
	}
	if reason != "" {
		e.recordNumericParallelDecline(ctx, reason, selection.plan, 0, nil)
		return 1, allowance
	}
	bound := max(buildbudget.Mul(selection.inputBytes, 2),
		buildbudget.Add(selection.inputBytes, selection.plan.OutputFloorBytes))
	limit := min(opts.Parallelism, memlimit.MergeConcurrency(e.cfg.MergeMemoryBytes, opts.Parallelism))
	for limit > 1 {
		share := min(allowance, memlimit.MergeShare(e.cfg.MergeMemoryBytes, limit))
		if share >= bound {
			return limit, share
		}
		limit--
	}
	e.recordNumericParallelDecline(ctx, "parallel_first_workspace", selection.plan, 0, nil)
	return 1, allowance
}

func parallelNumericGroup(selection boundedMergeSelection) bool {
	parts := selection.parts
	if len(parts) < 2 || len(selection.tiers) != 0 ||
		slices.ContainsFunc(parts, func(p *part) bool { return activeTiers(p.rollup) }) {
		return false
	}
	lo, hi := spanOf(parts)
	return timebucket.Fits(lo, hi, timebucket.Top())
}

type numericMergeBounds struct {
	lo, hi      int64
	first, last signal.SeriesID
	bounded     bool
}

func numericBounds(parts ...*part) numericMergeBounds {
	lo, hi := spanOf(parts)
	b := numericMergeBounds{lo: lo, hi: hi, bounded: true}
	for i, p := range parts {
		first, last, ok := partIDBounds(p)
		if !ok {
			b.bounded = false
			break
		}
		if i == 0 || first.Compare(b.first) < 0 {
			b.first = first
		}
		if i == 0 || last.Compare(b.last) > 0 {
			b.last = last
		}
	}
	return b
}

func (b numericMergeBounds) independent(other numericMergeBounds) bool {
	return b.hi < other.lo || other.hi < b.lo ||
		b.bounded && other.bounded && (b.last.Compare(other.first) < 0 || other.last.Compare(b.first) < 0)
}

func numericDiskReserve(parts []*part) diskguard.Reserve {
	// Leave room for rewritten rows as well as output indexes and catalogs.
	rows := int64(partRows(parts))
	return diskguard.Reserve{
		Bytes:  buildbudget.Add(partsBytes(parts), buildbudget.Mul(rows, 64)),
		Inodes: int64(len(parts))*flushObjectsPerPart + 1,
	}
}

func (e *Engine) numericMergeJobs(ctx context.Context, first numericMergeJob, src, readable []*part,
	capBytes int64, turn uint64, limit int,
) []numericMergeJob {
	jobs := []numericMergeJob{first}
	if limit < 2 {
		return jobs
	}
	if !parallelNumericGroup(first.selection) {
		e.recordNumericParallelDecline(ctx, "parallel_first_group", first.selection.plan, len(src), nil)
		return jobs
	}
	claimed := []numericMergeBounds{numericBounds(first.selection.parts...)}
	conflicts := func(bounds numericMergeBounds) bool {
		return slices.ContainsFunc(claimed, func(b numericMergeBounds) bool { return !b.independent(bounds) })
	}
	space := diskguard.New(diskguard.Reserve{Bytes: e.cfg.MinFreeBytes, Inodes: e.cfg.MinFreeInodes})
	batch := mergeplan.NewBatch(src, first.selection.parts, numericDiskReserve(first.selection.parts))
	for len(jobs) < limit && ctx.Err() == nil {
		eligible := slices.DeleteFunc(slices.Clone(batch.Remaining()), func(p *part) bool {
			return activeTiers(p.rollup) || conflicts(numericBounds(p))
		})
		if len(eligible) < minMergeParts {
			e.recordNumericParallelDecline(ctx, "parallel_no_independent", MergePlan{}, len(eligible), nil)
			break
		}
		cohorts := mergeCohorts(eligible, readable)
		opts := first.opts
		selection, err := e.selectBoundedMergeWithAllowance(ctx, cohorts, readable, opts, capBytes,
			e.mergeIdle(opts), turn, first.selection.allowance)
		if reason := numericParallelRejection(selection, conflicts, err); reason != "" {
			e.recordNumericParallelDecline(ctx, "parallel_"+reason, selection.plan, len(eligible), err)
			break
		}
		e.recordMergePlan(ctx, selection.plan, "selected")
		release, admitted, err := e.admitMergeBytes(ctx, true, selection.allowance)
		if err != nil || !admitted {
			reason := "parallel_pool_busy"
			if err != nil {
				reason = "parallel_admission_error"
			}
			e.recordNumericParallelDecline(ctx, reason, selection.plan, len(eligible), err)
			break
		}
		plan := selection.plan
		selection, err = e.prepareMergeWatermarks(ctx, cohorts, readable, opts, capBytes, e.mergeIdle(opts), turn, selection)
		if err != nil {
			release()
			e.recordNumericParallelDecline(ctx, "parallel_watermarks", plan, len(eligible), err)
			break
		}
		if reason := numericParallelRejection(selection, conflicts, nil); reason != "" {
			release()
			e.recordNumericParallelDecline(ctx, "parallel_repriced_"+reason, selection.plan, len(eligible), nil)
			break
		}
		e.mu.RLock()
		blocker := e.pressureMergeBlockerLocked(selection.parts, nil)
		e.mu.RUnlock()
		if blocker.reason != "" {
			release()
			e.recordNumericParallelDecline(ctx, "parallel_order_"+blocker.reason, selection.plan, len(eligible), nil)
			e.logParallelOrderBlocker(ctx, first.selection, selection, blocker)
			break
		}
		if e.shouldHoldSmallMerge(opts, selection.parts, src, selection.capBytes) {
			release()
			e.recordNumericParallelDecline(ctx, "parallel_timing_hold", selection.plan, len(eligible), nil)
			break
		}
		if err := batch.Claim(ctx, e.cfg.Backend, space, selection.parts, numericDiskReserve(selection.parts)); err != nil {
			release()
			e.recordNumericParallelDecline(ctx, "parallel_disk_refused", selection.plan, len(eligible), err)
			break
		}
		e.recordMergePlan(ctx, selection.plan, "admitted")
		jobs = append(jobs, numericMergeJob{selection: selection, release: release, opts: opts})
		claimed = append(claimed, numericBounds(selection.parts...))
	}
	return jobs
}

func numericParallelRejection(selection boundedMergeSelection, conflicts func(numericMergeBounds) bool, err error) string {
	switch {
	case errors.Is(err, errMergeInputMemory):
		return "input_memory"
	case err != nil:
		return "selection_error"
	case len(selection.parts) == 0:
		return "no_candidate"
	case !parallelNumericGroup(selection):
		return "group_ineligible"
	case conflicts(numericBounds(selection.parts...)):
		return "range_overlap"
	default:
		return ""
	}
}

func (e *Engine) logParallelOrderBlocker(
	ctx context.Context, first, selection boundedMergeSelection, blocker pressureMergeBlocker,
) {
	a, b := numericBounds(first.parts...), numericBounds(selection.parts...)
	zctx.From(ctx).Debug("numeric parallel merge ordering blocker",
		zap.String("prefix", e.cfg.Prefix), zap.String("reason", blocker.reason),
		zap.String("blocking_part", blocker.prefix), zap.Int64("blocking_min_time", blocker.lo), zap.Int64("blocking_max_time", blocker.hi),
		zap.Bool("blocking_series_bounded", blocker.bounded),
		zap.Stringer("blocking_first_series", blocker.first), zap.Stringer("blocking_last_series", blocker.last),
		zap.Bool("ordered_selection", selection.orderAnchor != nil),
		zap.Int64("first_min_time", a.lo), zap.Int64("first_max_time", a.hi),
		zap.Bool("first_series_bounded", a.bounded),
		zap.Stringer("first_first_series", a.first), zap.Stringer("first_last_series", a.last),
		zap.Int64("candidate_min_time", b.lo), zap.Int64("candidate_max_time", b.hi),
		zap.Bool("candidate_series_bounded", b.bounded),
		zap.Stringer("candidate_first_series", b.first), zap.Stringer("candidate_last_series", b.last))
}

func (e *Engine) recordNumericParallelDecline(ctx context.Context, reason string, plan MergePlan, eligible int, err error) {
	e.recordMergePlan(ctx, plan, reason)
	zctx.From(ctx).Debug("numeric parallel merge declined",
		zap.String("prefix", e.cfg.Prefix), zap.String("reason", reason),
		zap.Int("eligible_inputs", eligible), zap.Int("selected_inputs", plan.Selected),
		zap.Int64("allowance_bytes", plan.AllowanceBytes), zap.Error(err))
}

func (e *Engine) runNumericMergeJobs(ctx context.Context, jobs []numericMergeJob, readable []*part,
	stamp uint64, start int64, dropped int,
) (mergeResult, error) {
	res := mergeResult{parts: dropped}
	var err error
	retired := dropped
	mergeplan.Run(jobs, func(job *numericMergeJob) {
		job.started = time.Now()
		p := job.selection
		job.layout, job.err = e.planRollup(ctx, p.parts, start, job.opts.Downsample)
		if job.err == nil {
			job.out, job.err = e.buildMergeOutputs(ctx, p.parts, start, p.capBytes, job.layout, job.opts, p.inputBytes, p.allowance)
		}
	}, func(job *numericMergeJob) {
		if job.release != nil {
			defer job.release()
		}
		if err != nil {
			e.mu.Lock()
			e.retireLocked(job.out)
			e.mu.Unlock()
			e.reclaimRetired(ctx)
			return
		}
		if job.err != nil {
			err = job.err
			return
		}
		p := &job.selection
		e.stampRetention(p.parts, job.out, job.opts.RetainFrom)
		planMergeBlocks(p.parts, job.out)
		bytesIn, bytesOut := partsBytes(p.parts), partsBytes(job.out)
		ok, publishErr := e.publishMerge(ctx, p.parts, job.out, readable, stamp, job.layout, job.opts.RetainFrom)
		if publishErr != nil {
			closePartReaders(job.out)
			failure, mergeErr := e.pressureMergeFailure(ctx, publishErr, job.opts.Background, 0, len(p.parts), bytesIn, bytesOut)
			res.deferred = res.deferred || failure.deferred
			err = mergeErr
			return
		}
		if !ok {
			closePartReaders(job.out)
			return
		}
		e.smallMergeTiming = smallMergeTiming{}
		p.plan.OutputParts = len(job.out)
		e.recordMergePlan(ctx, p.plan, "completed")
		e.cfg.Obs.Merge.Outputs(ctx, metricSignal, int64(len(job.out)))
		res.parts += len(p.parts)
		res.bytesIn += bytesIn
		res.bytesOut += bytesOut
		if len(jobs) > 1 {
			e.cfg.Obs.Merge.Record(ctx, metricSignal, time.Since(job.started), int64(retired+len(p.parts)), bytesIn, bytesOut)
			retired = 0
			res.recorded = true
		}
	})
	return res, err
}
