package recordengine

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/diskguard"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/timebucket"
)

type recordMergeJob struct {
	parts    []*part
	grant    *mergeGrant
	trial    *recordMergeTrial
	out      []*part
	discard  []*part
	err      error
	started  time.Time
	schedule mergeSchedule
}

func (e *Engine) admitMergeJob(
	ctx context.Context, src []*part, capBytes int64, opts MergeOptions, reduce bool, trigger string,
) (recordMergeJob, error) {
	schedule := mergeSchedule{tier: -1, trigger: trigger}
	if opts.Background && !opts.Force && len(src) >= 2 && !retentionStraddler(src, opts.RetainFrom) {
		schedule.tier = mergeTier(src)
	}
	plan := e.planMergePath(ctx, src, capBytes, reduce && e.cfg.MergeAdmission != nil)
	metrics := e.cfg.Obs.Merge
	mode := plan.mode()
	metrics.RecordPath(ctx, e.cfg.Signal, mode, "selected")
	metrics.RecordWorkspace(ctx, e.cfg.Signal, mode, "planned", plan.bytes)
	if plan.writerGrowth > 0 && plan.bytes > memlimit.MergeBudget(e.cfg.MergeMemoryBytes) {
		metrics.RecordDecision(ctx, e.cfg.Signal, mode, "plan_over_limit")
		schedule.observe(ctx, e, "plan_over_limit")
		e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, plan.mode(), "deferred")
		return recordMergeJob{}, nil
	}
	grant, admitted, err := e.admitMerge(ctx, plan.bytes, opts.Background)
	if err != nil || !admitted {
		reason := "pool_refused"
		if err != nil {
			reason = "admission_error"
		}
		metrics.RecordDecision(ctx, e.cfg.Signal, mode, reason)
		schedule.observe(ctx, e, reason)
		e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, plan.mode(), "deferred")
		return recordMergeJob{}, err
	}
	metrics.RecordDecision(ctx, e.cfg.Signal, mode, "admitted")
	schedule.observe(ctx, e, "admitted")
	grant.vertical, grant.tight, grant.writerGrowth = plan.vertical, plan.tight, plan.writerGrowth
	job := recordMergeJob{parts: src, grant: grant, schedule: schedule}
	if reduce {
		job.trial = &recordMergeTrial{maxOutputs: len(src) - 1}
	}
	return job, nil
}

// admitFittingMergeJob retries the ladder with less fan-in before spending a build slot.
// Limiting the retries geometrically keeps manifest planning off the full candidate scan.
func (e *Engine) admitFittingMergeJob(
	ctx context.Context, selected []*part, opts MergeOptions, capBytes, start int64,
	parallel bool, trigger string, selectRun func(int) []*part,
) (recordMergeJob, error) {
	for len(selected) > 0 {
		if parallel && !parallelMergeGroup(selected, opts.RetainFrom) {
			e.cfg.Obs.Merge.RecordDecision(ctx, e.cfg.Signal, "any", "parallel_group_ineligible")
			break
		}
		if err := ctx.Err(); err != nil {
			return recordMergeJob{}, err
		}
		reduce := opts.Background && !opts.Force && e.requiresReduction(selected, start)
		job, err := e.admitMergeJob(ctx, selected, capBytes, opts, reduce, trigger)
		if job.grant != nil || err != nil || !reduce {
			return job, err
		}
		maxRun := (len(selected) + 1) / 2
		selected = selectRun(maxRun)
	}
	return recordMergeJob{}, nil
}

// SupportsParallelMerge reports whether the engine can admit parallel background merge jobs.
func (e *Engine) SupportsParallelMerge() bool {
	return e.cfg.MergeAdmission != nil && e.cfg.FlushAdmission != nil && e.streamsLocalMerges()
}

// mergeJobs plans under mergeRun using the same pinned snapshot for every job.
// Removing a selected group from the candidate slice claims its inputs for this turn.
func (e *Engine) mergeJobs(
	ctx context.Context, first recordMergeJob, src []*part, opts MergeOptions, capBytes, start int64, profile mergeProfile,
) []recordMergeJob {
	jobs := []recordMergeJob{first}
	limit := memlimit.MergeConcurrency(e.cfg.MergeMemoryBytes, opts.Parallelism)
	if limit < 2 || !opts.Background || opts.Force || !e.SupportsParallelMerge() ||
		!parallelMergeGroup(first.parts, opts.RetainFrom) {
		return jobs
	}

	remaining := slices.Clone(src)
	remove := func(group []*part) {
		remaining = slices.DeleteFunc(remaining, func(p *part) bool { return slices.Contains(group, p) })
	}
	remove(first.parts)

	space := diskguard.New(diskguard.Reserve{Bytes: e.cfg.MinFreeBytes, Inodes: e.cfg.MinFreeInodes})
	const tapeObjects = 1
	objects := e.flushObjectsPerPart() + tapeObjects
	if e.cfg.LogMerge.Small.BodyBloom == BodyBloomPaged || e.cfg.LogMerge.Large.BodyBloom == BodyBloomPaged {
		objects += 2 // the body Bloom pages and their directory.
	}
	bytes, inodes := parallelMergeDiskBytes(first.parts), int64(len(first.parts))*objects
	tryPromotion := mergeTier(first.parts) == 0
	for range limit - 1 {
		selectRun := func(width int) []*part {
			return e.selectMergePartsProfile(remaining, opts, capBytes, profile, width)
		}
		next := selectRun(maxTierParts)
		if len(next) == 0 {
			e.cfg.Obs.Merge.RecordDecision(ctx, e.cfg.Signal, "any", "parallel_no_candidates")
			break
		}
		var job recordMergeJob
		var err error
		if tryPromotion && parallelMergeGroup(next, opts.RetainFrom) {
			job, err = e.admitPromotion(ctx, remaining, src, opts, capBytes, profile, true)
		}
		if err == nil && job.grant == nil {
			job, err = e.admitFittingMergeJob(ctx, next, opts, capBytes, start, true, "regular", selectRun)
		}
		if err != nil || job.grant == nil {
			break
		}
		nextBytes, nextInodes := parallelMergeDiskBytes(job.parts), int64(len(job.parts))*objects
		if err := space.Admit(ctx, e.cfg.Backend, buildbudget.Add(bytes, nextBytes), inodes+nextInodes); err != nil {
			e.cfg.Obs.Merge.RecordDecision(ctx, e.cfg.Signal, job.grant.mode(), "parallel_disk_refused")
			job.schedule.observe(ctx, e, "disk_refused")
			job.grant.done()
			break
		}
		remove(job.parts)
		bytes += nextBytes
		inodes += nextInodes
		jobs = append(jobs, job)
		tryPromotion = tryPromotion && mergeTier(job.parts) == 0
	}
	return jobs
}

func parallelMergeGroup(src []*part, retainFrom int64) bool {
	if len(src) < 2 || retentionStraddler(src, retainFrom) {
		return false
	}
	lo, hi := spanOf(src)
	return timebucket.Fits(lo, hi, timebucket.Top())
}

// parallelMergeDiskBytes includes room for decoded writer output and the order tape.
func parallelMergeDiskBytes(src []*part) int64 {
	n := partsBytes(src)
	for _, p := range src {
		n = buildbudget.Add(n, p.decodedBytes())
	}
	return buildbudget.Add(n, buildbudget.Mul(partRows(src), mergeTapeRunBytes))
}

func (e *Engine) runMergeJobs(
	ctx context.Context, jobs []recordMergeJob, src []*part, profile mergeProfile, stamp uint64,
	capBytes, start int64, opts MergeOptions, dropped int, started time.Time, abandoned *[]*part,
) (mergeResult, error) {
	defer func() {
		for i := range jobs {
			jobs[i].grant.done()
		}
	}()
	e.mergeDeferred.Store(false)

	e.cfg.Obs.Merge.RecordBatch(ctx, e.cfg.Signal, int64(len(jobs)))
	for i := range jobs {
		e.recordPromotionStart(ctx, jobs[i].schedule)
	}
	var done []chan struct{}
	if len(jobs) == 1 {
		e.buildMergeJob(ctx, &jobs[0], start, capBytes, false)
	} else {
		done = make([]chan struct{}, len(jobs))
		for i := range jobs {
			done[i] = make(chan struct{})
			go func() {
				defer close(done[i])
				e.buildMergeJob(ctx, &jobs[i], start, capBytes, true)
			}()
		}
	}

	// Publish in plan order, so workers finishing in a different order cannot
	// change the order of equal-timestamp records in future reads and merges.
	var err error
	res := mergeResult{parts: dropped}
	retired := dropped
	for i := range jobs {
		if done != nil {
			<-done[i]
		}
		job := &jobs[i]
		*abandoned = append(*abandoned, job.discard...)
		if err != nil {
			*abandoned = append(*abandoned, job.out...)
			job.grant.done()
			continue
		}
		var result mergeResult
		result, err = e.publishMergeJob(ctx, src, job, profile, stamp, capBytes, opts.RetainFrom, abandoned)
		res.parts += result.parts
		res.outputs += result.outputs
		res.bytesIn += result.bytesIn
		res.bytesOut += result.bytesOut
		res.deferred = res.deferred || result.deferred
		if err == nil && result.parts > 0 {
			e.recordPromotionProgress(ctx, job, result.outputs)
			mergeStarted := job.started
			if len(jobs) == 1 {
				mergeStarted = started
			}
			e.cfg.Obs.Merge.Record(ctx, e.cfg.Signal, time.Since(mergeStarted), int64(retired+result.parts), result.bytesIn, result.bytesOut)
			retired = 0
			if result.outputs > 0 {
				e.cfg.Obs.Merge.Outputs(ctx, e.cfg.Signal, int64(result.outputs))
			}
		}
		job.grant.done()
	}
	if err == nil && retired > 0 {
		e.cfg.Obs.Merge.Record(ctx, e.cfg.Signal, time.Since(started), int64(retired), 0, 0)
	}

	return res, err
}

func (e *Engine) buildMergeJob(ctx context.Context, job *recordMergeJob, start, capBytes int64, parallel bool) {
	defer e.cfg.Obs.Merge.BuildStarted(ctx, e.cfg.Signal)()
	attrs := []attribute.KeyValue{
		attribute.String("storage.merge.planned_mode", job.grant.mode()),
		attribute.Int64("storage.merge.planned_workspace_bytes", job.grant.bytes),
		attribute.Int64("storage.merge.horizontal_writer_growth_bytes", job.grant.writerGrowth),
	}
	attrs = job.schedule.traceAttributes(attrs)
	if parallel {
		var span trace.Span
		ctx, span = e.cfg.Obs.Tracer.Start(ctx, "recordengine.merge.build", trace.WithAttributes(attrs...))
		defer span.End()
	} else {
		trace.SpanFromContext(ctx).SetAttributes(attrs...)
	}
	job.started = time.Now()
	job.out, job.discard, job.err = e.compact(ctx, job.parts, start, capBytes, job.grant, job.trial)
}
