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
	parts   []*part
	grant   *mergeGrant
	trial   *recordMergeTrial
	out     []*part
	discard []*part
	err     error
	started time.Time
}

func (e *Engine) admitMergeJob(
	ctx context.Context, src []*part, capBytes, start int64, opts MergeOptions,
) (recordMergeJob, error) {
	plan := e.planMergePath(ctx, src, capBytes)
	e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, plan.mode(), "selected")
	grant, admitted, err := e.admitMerge(ctx, plan.bytes, opts.Background)
	if err != nil || !admitted {
		e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, plan.mode(), "deferred")
		return recordMergeJob{}, err
	}
	grant.vertical, grant.tight = plan.vertical, plan.tight
	job := recordMergeJob{parts: src, grant: grant}
	if opts.Background && !opts.Force && e.requiresReduction(src, start) {
		job.trial = &recordMergeTrial{maxOutputs: len(src) - 1}
	}
	return job, nil
}

// mergeJobs plans under mergeRun using the same pinned snapshot for every job.
// Removing a selected group from the candidate slice claims its inputs for this turn.
func (e *Engine) mergeJobs(
	ctx context.Context, first recordMergeJob, src []*part, opts MergeOptions, capBytes, start int64, profile mergeProfile,
) []recordMergeJob {
	jobs := []recordMergeJob{first}
	limit := memlimit.MergeConcurrency(e.cfg.MergeMemoryBytes, opts.Parallelism)
	if limit < 2 || !opts.Background || opts.Force || e.cfg.MergeAdmission == nil ||
		e.cfg.FlushAdmission == nil || !e.hybridMerge() || !parallelMergeGroup(first.parts, opts.RetainFrom) {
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
	bytes, inodes := parallelMergeDiskBytes(first.parts), int64(len(first.parts))*objects
	for range limit - 1 {
		next := e.selectMergePartsProfile(remaining, opts, capBytes, profile)
		if !parallelMergeGroup(next, opts.RetainFrom) {
			break
		}
		remove(next)
		nextBytes, nextInodes := parallelMergeDiskBytes(next), int64(len(next))*objects
		if err := space.Admit(ctx, e.cfg.Backend, buildbudget.Add(bytes, nextBytes), inodes+nextInodes); err != nil {
			break
		}
		job, err := e.admitMergeJob(ctx, next, capBytes, start, opts)
		if err != nil || job.grant == nil {
			continue
		}
		bytes += nextBytes
		inodes += nextInodes
		jobs = append(jobs, job)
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
	capBytes, start, retainFrom int64, dropped int, started time.Time, abandoned *[]*part,
) (mergeResult, error) {
	defer func() {
		for i := range jobs {
			jobs[i].grant.done()
		}
	}()
	e.mergeDeferred.Store(false)

	e.cfg.Obs.Merge.RecordBatch(ctx, e.cfg.Signal, int64(len(jobs)))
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
		result, err = e.publishMergeJob(ctx, src, job, profile, stamp, capBytes, retainFrom, abandoned)
		res.parts += result.parts
		res.outputs += result.outputs
		res.bytesIn += result.bytesIn
		res.bytesOut += result.bytesOut
		res.deferred = res.deferred || result.deferred
		if err == nil && result.parts > 0 {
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
	attrs := []attribute.KeyValue{
		attribute.String("storage.merge.planned_mode", job.grant.mode()),
		attribute.Int64("storage.merge.planned_workspace_bytes", job.grant.bytes),
	}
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
