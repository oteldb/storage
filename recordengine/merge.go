package recordengine

import (
	"context"
	"iter"
	"slices"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/mergestream"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/timebucket"
)

// Merge compacts one bounded group and applies retention (unix-nanosecond cutoff; ≤ 0 disables it).
// Records sharing a timestamp remain in source order; compaction does not deduplicate them.
func (e *Engine) Merge(ctx context.Context, retainFrom int64) error {
	return e.MergeWith(ctx, MergeOptions{RetainFrom: retainFrom})
}

// MergeOptions parameterizes a merge. The zero value is a plain compaction.
type MergeOptions struct {
	// RetainFrom drops records older than this absolute unix-nanosecond cutoff (retention);
	// ≤ 0 disables it.
	RetainFrom int64
	// RetentionBoundBy is the policy bound behind RetainFrom, for observability only.
	RetentionBoundBy RetentionBound
	// Background marks this merge as the maintenance loop's own, where declining costs nothing: if
	// the process merge budget ([Config.MergeAdmission]) is fully committed the merge is skipped and
	// the next cycle retries it, rather than waiting.
	//
	// It is opt-in because waiting is the safe default. A caller that asked for a merge — an
	// operator command, a test, an embedder driving the engine itself — must get one, not a silent
	// no-op; the maintenance loop is the only caller for which the opposite is true, because it runs
	// on one goroutine that also services flush pressure and must not park on a busy budget.
	// Partial-retention rewrites are coalesced for one hour; Force bypasses that interval.
	Background bool
	// Force waives the write-amplification guards immediately. Disk size, memory admission,
	// source count and the time-bucket ladder still bound the merge.
	Force bool

	// Parallelism sets the maximum number of disjoint jobs in a background merge turn.
	// The default is one. Each job must independently reserve its workspace.
	Parallelism int

	retentionNow time.Time
}

// MergeWith is [Engine.Merge] with the merge parameterized: the one background-merge entry point,
// so compaction, retention, and a forced compaction are the same pass over the immutable parts.
func (e *Engine) MergeWith(ctx context.Context, opts MergeOptions) error {
	_, err := e.MergeStep(ctx, opts)
	return err
}

// MergeStep is [Engine.MergeWith], reporting whether a successful pass compacted or retired parts.
// Retention may change parts even when compaction is deferred.
func (e *Engine) MergeStep(ctx context.Context, opts MergeOptions) (changed bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	retainFrom := opts.RetainFrom
	ctx = e.cfg.Obs.Base(obs.WithTenant(ctx, e.cfg.Tenant))
	e.recordRetentionRequest(opts.RetainFrom, opts.RetentionBoundBy)
	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "recordengine.merge",
		trace.WithAttributes(attribute.String("storage.prefix", e.cfg.Prefix)))
	defer span.End()

	e.mergeRunning.Add(1)
	defer e.mergeRunning.Add(-1)

	startNs := time.Now()
	log := zctx.From(ctx)
	log.Debug("merge requested",
		zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
		zap.Int64("retain_from", retainFrom), zap.Bool("force", opts.Force))

	// A fenced engine would do the whole merge, and repair's peer fetches, only for the commit to
	// refuse them.
	if err := e.fence(); err != nil {
		return false, err
	}

	// Repair first: a part pulled back from a peer joins this cycle's compaction, and a merge that
	// cannot repair still compacts.
	// Repair commits under the tenure too, so it has to be established before repair runs.
	if err := e.establishTenure(ctx); err != nil {
		return false, err
	}

	e.repairWants(ctx)

	res, err := e.merge(ctx, opts)
	if err != nil {
		span.RecordError(err)
		log.Error("merge failed",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix), zap.Error(err), zap.Duration("elapsed", time.Since(startNs)))

		return res.parts > 0, err
	}

	if res.parts > 0 {
		span.SetAttributes(attribute.Int("storage.merge.parts_in", res.parts),
			attribute.Int("storage.merge.parts_out", res.outputs),
			attribute.Int64("storage.merge.bytes_out", res.bytesOut))
		// deferred says those parts were dropped by retention, not compacted; see the metric engine.
		log.Debug("merged parts",
			zap.Bool("deferred", res.deferred),
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
			zap.Int("parts_in", res.parts), zap.Int("parts_out", res.outputs), zap.Int64("bytes_in", res.bytesIn),
			zap.Int64("bytes_out", res.bytesOut), zap.Duration("took", time.Since(startNs)))
	} else if !res.deferred {
		log.Debug("merge no-op (nothing to compact)",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix))
	}

	return res.parts > 0, nil
}

// merge writes off the engine lock, publishes under it, then reclaims retired inputs.
// Failed outputs are discarded after releasing flushMu and the memory grant.
func (e *Engine) merge(ctx context.Context, opts MergeOptions) (mergeResult, error) {
	var abandoned []*part

	res, err := e.mergeHeld(ctx, opts, &abandoned)
	e.discardOutputs(ctx, abandoned)

	return res, err
}

// mergeHeld is [Engine.merge] under flushMu and the merge's grant. It leaves the outputs a failure
// abandons in abandoned.
func (e *Engine) mergeHeld(ctx context.Context, opts MergeOptions, abandoned *[]*part) (mergeResult, error) {
	started := time.Now()
	opts = e.retentionOptions(opts)
	retainFrom := opts.RetainFrom

	unlock := e.lockMerge()
	defer unlock()

	// The tenure the inputs were chosen under: a merge that outlives it commits nothing.
	stamp := e.term()

	// Plan (under lock): snapshot the source parts (immutable backing). Output part ids are minted one
	// at a time, as the parts are written.
	e.mu.Lock()

	if err := e.establishTenureLocked(ctx); err != nil {
		e.mu.Unlock()

		return mergeResult{}, err
	}

	src, releaseSources, err := e.pinMergeSourcesLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return mergeResult{}, err
	}
	defer releaseSources()
	e.mu.Unlock()

	capBytes := e.mergeCapBytes(ctx)
	e.lastMergeCap.Store(capBytes)

	// Retention first, and without decoding: a part every one of whose records is older than the
	// cutoff is dropped whole rather than rewritten into nothing.
	src, dropped, err := e.dropExpired(ctx, src, retainFrom)
	if err != nil {
		return mergeResult{}, err
	}

	profile := e.mergeProfile()
	e.mergeFeedback.prune(src)
	selectRun := func(width int) []*part { return e.selectMergePartsProfile(src, opts, capBytes, profile, width) }
	selected := selectRun(maxTierParts)
	if len(selected) == 0 {
		e.clearPromotionWaits(ctx)
		if dropped == 0 {
			if !e.speculativeMergeBackoff(opts, capBytes) {
				e.idleMerges.Add(1)
			}
			// A no-op is indistinguishable from a healthy engine without the shape of what it looked
			// at; these are the exact inputs to that decision (mirrors the metric engine).
			sh := e.shapeOf(src, opts, capBytes)
			zctx.From(ctx).Debug("merge selected nothing",
				zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
				zap.Int("parts", sh.Parts), zap.Int("sealed", sh.Sealed),
				zap.Int64("cap_bytes", sh.CapBytes), zap.Int("eligible", sh.Backlog),
				zap.Float64("best_multiplier", sh.BestMultiplier),
				zap.Int("idle_rounds", sh.IdleRounds), zap.Int("waive_after", sh.WaiveAfter),
				zap.Bool("rewrite_backoff", sh.RewriteBackoff))
		}

		e.mergeDeferred.Store(false)
		e.reclaimRetired(ctx) // nothing to compact, but still sweep pending deletions

		if dropped > 0 {
			e.cfg.Obs.Merge.Record(ctx, e.cfg.Signal, time.Since(started), int64(dropped), 0, 0)
		}
		return mergeResult{parts: dropped}, nil
	}

	start := minInt64
	if retainFrom > 0 {
		start = retainFrom
	}

	var first recordMergeJob
	if opts.Background && !opts.Force && !retentionStraddler(selected, retainFrom) {
		first, err = e.admitPromotion(ctx, src, src, opts, capBytes, profile, false)
	}
	if err == nil && first.grant == nil {
		first, err = e.admitFittingMergeJob(ctx, selected, opts, capBytes, start, false, "regular", selectRun)
	}
	if err != nil || first.grant == nil {
		if err == nil {
			if dropped > 0 {
				e.cfg.Obs.Merge.Record(ctx, e.cfg.Signal, time.Since(started), int64(dropped), 0, 0)
			}
			return e.deferMerge(ctx, dropped, len(selected)), nil
		}
		e.mergeDeferred.Store(false)
		return mergeResult{parts: dropped}, err
	}
	jobs := e.mergeJobs(ctx, first, src, opts, capBytes, start, profile)
	return e.runMergeJobs(ctx, jobs, src, profile, stamp, capBytes, start, opts, dropped, started, abandoned)
}

func (e *Engine) publishMergeJob(
	ctx context.Context, src []*part, job *recordMergeJob, profile mergeProfile, stamp uint64,
	capBytes, retainFrom int64, abandoned *[]*part,
) (mergeResult, error) {
	selected, trial, newParts, err := job.parts, job.trial, job.out, job.err

	if errors.Is(err, errMergeNoGain) {
		job.schedule.observe(ctx, e, "no_gain")
		e.cfg.Obs.Merge.EarlyStop(ctx, e.cfg.Signal, trial.limit)
		e.rejectMerge(ctx, src, selected, profile, capBytes, len(selected), trial.diskLimited, trial.discarded, trial.rowsPerOutput)
		return mergeResult{}, nil
	}

	if errors.Is(err, errMergeDeclined) {
		job.schedule.observe(ctx, e, "build_deferred")
		e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, job.grant.mode(), "deferred")
		return e.deferMerge(ctx, 0, len(selected)), nil
	}

	if err != nil {
		return mergeResult{}, err
	}

	if !e.usefulMerge(selected, newParts) {
		job.schedule.observe(ctx, e, "no_gain")
		diskLimited := slices.ContainsFunc(newParts, func(p *part) bool { return p.mergeDiskSealed })
		e.rejectMerge(ctx, src, selected, profile, capBytes, len(newParts), diskLimited, partsBytes(newParts),
			partRows(newParts)/int64(len(newParts)))
		*abandoned = append(*abandoned, newParts...)
		return mergeResult{}, nil
	}
	e.idleMerges.Store(0)

	e.stampRetention(selected, newParts, retainFrom)
	planMergeBlocks(selected, newParts)

	// Publish (under lock): swap the selected parts for the merged one(s) copy-on-write (keeping every
	// unselected part, including any a concurrent flush may have added) and persist the index. The
	// sources are retired — queued for backend deletion — only once that commit succeeds: the persisted
	// index is what a restart and every other replica read, so a part it still names must never become
	// reclaimable. A failed commit rolls the swap back to the committed set and deletes the merge output,
	// unless the commit may have landed: then the index may name it, and only the next
	// [Engine.LoadParts], which reads that index, can tell an orphan from a part. The retired parts'
	// objects are deleted by reclaimRetired once their readers drain.
	removed := make(map[string]struct{}, len(selected))
	for _, p := range selected {
		removed[p.prefix] = struct{}{}
	}

	e.mu.Lock()
	if !e.mergeSourcesLive(selected) {
		*abandoned = append(*abandoned, newParts...)
		e.mu.Unlock()
		return mergeResult{}, nil
	}
	next := replaceParts(e.parts, removed, newParts...)

	if err = e.commitIndexLocked(ctx, next, e.flushedEpoch, stamp); err != nil {
		e.mu.Unlock()

		if !commitMayHaveLanded(err) {
			*abandoned = append(*abandoned, newParts...)
		} else {
			for _, p := range newParts {
				p.closeReaders()
			}
		}

		return mergeResult{}, err
	}

	e.parts = next
	e.retireLocked(selected)
	e.mergeFeedback.prune(e.parts)
	// Rows that did not survive the merge are retention's work: the records are gone, so the
	// identities naming them may be dead too. Merging without dropping rows leaves every identity
	// backed, so it arms nothing.
	if partRows(newParts) < partRows(selected) {
		e.identityDirty = true
	}

	e.mu.Unlock()
	e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, job.grant.mode(), "published")
	if retentionStraddler(selected, retainFrom) {
		e.cfg.Obs.Retention.Rewritten(ctx, e.cfg.Signal)
	}

	e.reclaimRetired(ctx)

	return mergeResult{parts: len(selected), outputs: len(newParts), bytesIn: partsBytes(selected), bytesOut: partsBytes(newParts)}, nil
}

// deferMerge records a merge the process merge budget could not admit. It is remembered so the
// facade can order this engine first next cycle; see the metric engine.
func (e *Engine) deferMerge(ctx context.Context, dropped, selected int) mergeResult {
	e.mergeDeferred.Store(true)
	e.cfg.Obs.Merge.Deferred(ctx, e.cfg.Signal)
	zctx.From(ctx).Debug("merge deferred; required workspace is unavailable",
		zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
		zap.Int("selected", selected))
	e.reclaimRetired(ctx)

	return mergeResult{deferred: true, parts: dropped}
}

// mergeResult is what one merge moved: the source parts it compacted (including those retention
// dropped whole) and the bytes it read and wrote. bytesOut over bytesIn is the merge's write
// amplification, which no part count shows.
type mergeResult struct {
	parts, outputs    int
	bytesIn, bytesOut int64
	// deferred reports that a run was selected but the process merge budget had nothing to give it,
	// so nothing was compacted. It is not an error: the next cycle retries.
	deferred bool
}

// partsBytes sums stored column bytes.
func partsBytes(ps []*part) int64 {
	var n int64
	for _, p := range ps {
		n += p.sizeBytes()
	}

	return n
}

// dropExpired retires every part retention has emptied — one whose newest record is already older
// than the cutoff, so not a single row would survive a rewrite — and returns the parts that remain
// plus the number dropped. Retention on such a part is a manifest edit, not a decode: the merge
// path would otherwise read it whole, re-encode nothing, and write an empty result. It is what
// makes retention cost O(1) in the expired data rather than O(bytes).
//
// The drop publishes like any merge — copy-on-write swap, index commit, then retire — so a failed
// commit rolls back and the parts stay live. The retired parts' objects, including their side-store
// and bloom sidecars (all written under the part prefix), are reclaimed by [deletePart].
func (e *Engine) dropExpired(ctx context.Context, src []*part, retainFrom int64) ([]*part, int, error) {
	if retainFrom <= 0 {
		return src, 0, nil
	}

	var expired []*part

	for _, p := range src {
		if p.maxTime < retainFrom {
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

	if err := e.commitIndexLocked(ctx, next, e.flushedEpoch, e.term()); err != nil {
		e.mu.Unlock()

		return nil, 0, err
	}

	e.parts = next
	e.retireLocked(expired)
	// Every record these parts held is gone, so the identities naming them may be dead — the same
	// reasoning as a merge that drops rows, and the identity prune has something to find.
	e.identityDirty = true
	e.mu.Unlock()
	e.cfg.Obs.Retention.Dropped(ctx, e.cfg.Signal, int64(len(actual)), partsBytes(actual))

	remaining := make([]*part, 0, len(src)-len(expired))

	for _, p := range src {
		if _, drop := removed[p.prefix]; !drop {
			remaining = append(remaining, p)
		}
	}

	zctx.From(ctx).Debug("dropped expired parts",
		zap.String("prefix", e.cfg.Prefix), zap.Int("parts", len(expired)),
		zap.Int64("retain_from", retainFrom))

	return remaining, len(expired), nil
}

// mergeSidecars unions the side-store sidecars of the compacted parts, keeps what the new part's
// refs reach, and writes the result under the new part. No-op when the engine has no side store.
// Content-addressing makes the union a plain dedup — no id remap.
func (e *Engine) mergeSidecars(ctx context.Context, old []*part, newPrefix string, refs iter.Seq[[]byte]) error {
	if e.cfg.SideStore == nil {
		return nil
	}

	parts := make([]map[string][]byte, 0, len(old))
	for _, p := range old {
		m, err := loadSidecars(ctx, e.cfg.Backend, p.prefix, e.cfg.SideStore.Names())
		if err != nil {
			return err
		}

		parts = append(parts, m)
	}

	merged, err := e.cfg.SideStore.Union(parts, refs)
	if err != nil {
		return err
	}

	stored, err := e.cfg.SideStore.Stored(merged)
	if err != nil {
		return err
	}

	return writeSidecars(ctx, e.cfg.Backend, newPrefix, stored)
}

// compact streams selected inputs into day writers, sealing on encoded bytes and resident state.
// It returns both published candidates and the failed attempts' outputs to discard.
func (e *Engine) compact(
	ctx context.Context, src []*part, start, capBytes int64, grant *mergeGrant, trial *recordMergeTrial,
) (out, abandoned []*part, err error) {
	if grant == nil {
		plan := e.planMergePath(ctx, src, capBytes, false)
		grant = &plan
	}

	if grant.vertical {
		e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, "vertical", "started")
		out, abandoned, err = e.tryVertical(ctx, src, start, capBytes, grant)
		if !errors.Is(err, errVerticalLimit) {
			return out, abandoned, err
		}
		grant.vertical = false
	}
	e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, "horizontal", "started")
	for {
		out, err = e.compactStreamed(ctx, src, start, capBytes, grant, trial)
		if err == nil {
			return out, abandoned, nil
		}

		abandoned = append(abandoned, out...)

		// Rows of the disordered stream may already be written out of order, so the attempt is redone
		// with that source decoded whole, which sorts what it serves.
		var disorder *sourceDisorderError
		if !errors.As(err, &disorder) {
			return nil, abandoned, err
		}

		src[disorder.src].tsDisorder.Store(true)
	}
}

// discardTimeout bounds how long a failed merge spends deleting its outputs. The deletes outlive a
// canceled ctx, the likeliest reason the merge failed, but not a backend that stops answering.
const discardTimeout = 30 * time.Second

// discardOutputs deletes the parts a failed merge wrote, best-effort: a part it cannot delete within
// [discardTimeout] is left for [Engine.LoadParts] to sweep.
func (e *Engine) discardOutputs(ctx context.Context, parts []*part) {
	if len(parts) == 0 {
		return
	}

	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()

	for i, p := range parts {
		p.closeReaders()
		if err := deletePart(dctx, e.cfg.Backend, p.prefix); err != nil {
			zctx.From(ctx).Warn("merge could not delete an output part it abandoned",
				zap.String("signal", e.cfg.Signal), zap.String("part", p.prefix),
				zap.Int("left", len(parts)-i), zap.Error(err))

			if dctx.Err() != nil {
				return
			}
		}
	}
}

// compactStreamed is one attempt at [Engine.compact]. Once it has written a part, a failure returns
// the parts it sealed, and the one it failed to finish, with the error.
func (e *Engine) compactStreamed(
	ctx context.Context, src []*part, start, capBytes int64, grant *mergeGrant, trial *recordMergeTrial,
) ([]*part, error) {
	ctx = obs.WithWritePhase(ctx, "record_merge")
	partBytes := e.horizontalPartTarget(src, e.mergePartBytes(capBytes))
	runBytes := e.mergeRunBytes()

	trial.start(src)

	// One set of compressors for every day writer of the merge: a pool per writer would keep an
	// encoder per open day.
	coders, err := e.newMergeCoders(ctx, src)
	if err != nil {
		return nil, err
	}

	sources, writerLimit, appendReserve, err := e.openGranted(ctx, src, grant, coders, runBytes, e.writerFinishFloor(src))
	if err != nil {
		return nil, err
	}

	defer closeMergeSources(sources)

	writerLimit, err = e.topMergeWriter(ctx, grant, writerLimit, len(src))
	if err != nil {
		return nil, err
	}
	e.reportOverBudget(ctx, grant.bytes)

	outputs := recordMergeOutputs{trial: trial}
	if e.canHandoffWrittenPart() {
		const maxHandoffBytes = 8 << 20
		outputs.handoffLimit = maxHandoffBytes
		if writerLimit > 0 {
			outputs.handoffLimit = min(outputs.handoffLimit, writerLimit/16)
		}
	}
	span := trace.SpanFromContext(ctx)
	e.traceMergeWriterBudget(span, src, grant.bytes, coders.workspace(), writerLimit, appendReserve)

	reused := e.mergeBlooms(src, start, partBytes)
	router := timebucket.Router[*recordPartStreamWriter]{
		Open: func(int64) (*recordPartStreamWriter, error) {
			if err := trial.open(len(outputs.sealed)); err != nil {
				return nil, err
			}
			w, err := e.newHorizontalWriter(ctx, src, coders, reused)
			// If this writer splits, its union is still a safe superset. Later outputs
			// rebuild their filters so the run cannot duplicate the union per output.
			reused = nil
			return w, err
		},
		Finish: func(w *recordPartStreamWriter) error {
			return outputs.finish(ctx, w)
		},
		Resident:      (*recordPartStreamWriter).residentBytes,
		Held:          func() int64 { return int64(len(outputs.sealed)) * sealedPartBytes },
		MaxOpen:       timebucket.MaxOpenWriters,
		ResidentLimit: writerLimit,
		ReserveRun:    appendReserve,
		Grow: func(required int64) (int64, error) {
			limit, err := e.growMergeWriter(ctx, grant, writerLimit, required)
			writerLimit = limit
			return limit, err
		},
	}

	// A part under way holds column objects the backend has not published yet; leaving on any path
	// but Close must release them rather than strand them.
	defer router.Drop((*recordPartStreamWriter).abort)
	defer func() {
		metrics := e.cfg.Obs.Merge
		peak, _ := router.Peak()
		metrics.RecordWorkspace(ctx, e.cfg.Signal, "horizontal", "grant", grant.bytes)
		metrics.RecordWorkspace(ctx, e.cfg.Signal, "horizontal", "writer_limit", writerLimit)
		metrics.RecordWorkspace(ctx, e.cfg.Signal, "horizontal", "writer_peak", peak)
		metrics.RecordSeals(ctx, e.cfg.Signal, "resident_or_open", outputs.bounded)
		metrics.RecordSeals(ctx, e.cfg.Signal, "disk", outputs.disk)
	}()
	if span.IsRecording() {
		defer func() {
			peak, run := router.Peak()
			span.SetAttributes(
				attribute.Int64("storage.merge.grant_bytes", grant.bytes),
				attribute.Int64("storage.merge.writer_limit_bytes", writerLimit),
				attribute.Int("storage.merge.sealed_resident_or_open_limit", outputs.bounded),
				attribute.Int("storage.merge.sealed_disk_limit", outputs.disk),
				attribute.Int("storage.merge.sealed_eof", len(outputs.sealed)-outputs.bounded-outputs.disk),
				attribute.Int64("storage.merge.writer_peak_bytes", peak),
				attribute.Int64("storage.merge.largest_append_bytes", run),
			)
		}()
	}

	var (
		keys mergestream.Keys
		heap runHeap
	)

	mergeKeys(src, &keys)

	for keys.Next() {
		id := keys.Key()
		if mergeSkipStream != nil && mergeSkipStream(id) {
			continue
		}

		if err := heap.reset(sources, id, start); err != nil {
			return outputs.written(), err
		}

		u := idToU128(id)

		for heap.len() > 0 {
			ts := heap.items[0].ts
			dayEnd := timebucket.End(ts, timebucket.Top())

			err := router.Append(ts, func(w *recordPartStreamWriter) (bool, error) {
				before := w.rows
				if err := heap.fill(w, u, dayEnd, runBytes); err != nil {
					return false, err
				}
				trial.appended(w.rows - before)

				w.diskSealed = partBytes > 0 && w.w.EncodedBytes() >= partBytes
				return w.diskSealed, nil
			})
			if err != nil {
				return outputs.written(), err
			}
		}
	}

	if err := checkDrained(src, sources); err != nil {
		return outputs.written(), err
	}

	outputs.eof = true
	if err := router.Close(); err != nil {
		return outputs.written(), err
	}

	// The writers are finished; the sources and the coders go before the outputs open.
	closeMergeSources(sources)
	clear(sources)

	coders = nil

	out, err := e.openSealed(ctx, outputs.sealed, grant)
	if err != nil {
		return outputs.written(), err
	}

	if mergeResidentObserver != nil {
		peak, run := router.Peak()
		mergeResidentObserver(peak, run, writerLimit, grant.bytes)
	}

	return out, nil
}

func (e *Engine) traceMergeWriterBudget(span trace.Span, src []*part, grant, encoder, writerLimit, appendReserve int64) {
	if !span.IsRecording() {
		return
	}
	var pending, compressedBytes int64
	for _, p := range src {
		if e.compressionForces(p) {
			pending++
		} else {
			compressedBytes += p.sizeBytes()
		}
	}
	span.SetAttributes(
		attribute.Int("storage.merge.selected", len(src)),
		attribute.Int64("storage.merge.recompression_inputs", pending),
		attribute.Int64("storage.merge.current_codec_input_bytes", compressedBytes),
		attribute.Int64("storage.merge.nominal_bytes", e.mergeMemoryBudgetBytes()),
		attribute.Int64("storage.merge.grant_bytes", grant),
		attribute.Int64("storage.merge.encoder_bytes", encoder),
		attribute.Int64("storage.merge.writer_limit_bytes", writerLimit),
		attribute.Int64("storage.merge.append_reserve_bytes", appendReserve),
	)
}

// openSealed opens outputs whose metadata did not fit the writer's handoff budget after the merge
// has finished scanning inputs. A disk open needs a temporary stream-id array beside the metadata
// of the other outputs. Top up without waiting and report any excess when the grant cannot grow.
func (e *Engine) openSealed(ctx context.Context, sealed []sealedPart, grant *mergeGrant) (_ []*part, err error) {
	const idBytes = 16

	out := make([]*part, 0, len(sealed))
	defer func() {
		if err != nil {
			for _, p := range out {
				p.closeReaders()
			}
		}
	}()

	var held int64
	for _, s := range sealed {
		held += s.handoffBytes
	}

	for _, s := range sealed {
		need := held
		if s.part == nil {
			need += int64(s.rows) * idBytes
		}
		if grant.bytes > 0 && need > grant.bytes {
			topped, err := grant.top(ctx, need-grant.bytes)
			if err != nil {
				return nil, err
			}

			if !topped {
				over := need - grant.bytes
				e.cfg.Obs.Merge.OverBudget(ctx, e.cfg.Signal, over)
				zctx.From(ctx).Warn("merge opens its written parts past its grant",
					zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
					zap.Int64("need", need), zap.Int64("grant", grant.bytes))
				grant.bytes = need
			}
		}

		p := s.part
		if p == nil {
			p, err = openPart(ctx, e.cfg.Backend, e.cfg.Schema, s.prefix, e.cfg.Obs.Corruption, e.readCompressors)
			if err != nil {
				return nil, err
			}
			held += p.residentBytes()
		}

		p.minTime, p.maxTime = s.minT, s.maxT
		p.mergeDiskSealed = s.diskSealed
		out = append(out, p)
	}

	return out, nil
}

// mergeResidentObserver, when non-nil, receives after each merge the most its open writers held in
// RAM together, the most one append added, what the writers were limited to, and the merge's grant.
// Test seam only.
var mergeResidentObserver func(peak, run, limit, grant int64)

// openGranted opens the merge's sources and splits its grant ([mergeWriterBudget]). The grant was
// reserved from the sources' manifests, which cover what they open to; a source its manifest could
// not bound may leave it short, and the merge then tops it up without waiting, or — when it may wait
// — drops the sources, hands the grant back and queues for the whole, so it holds nothing it was not
// granted while it waits. One that may not wait is declined.
func (e *Engine) openGranted(
	ctx context.Context, src []*part, grant *mergeGrant, coders *mergeCoders, runBytes, finish int64,
) (sources []mergeSource, limit, reserve int64, err error) {
	for {
		if sources, err = e.openMergeSources(ctx, src); err != nil {
			return nil, 0, 0, err
		}

		limit, reserve, need := mergeWriterBudget(e.cfg.Schema, grant.bytes, sources, coders, runBytes, finish)
		need = buildbudget.Add(need, grant.writerGrowth)
		if grant.bytes == 0 || need <= grant.bytes {
			return sources, limit, reserve, nil
		}

		if grant.writerGrowth > 0 && need > memlimit.MergeBudget(e.cfg.MergeMemoryBytes) {
			closeMergeSources(sources)
			return nil, 0, 0, errMergeDeclined
		}
		topped, err := grant.top(ctx, need-grant.bytes)
		switch {
		case err != nil:
			closeMergeSources(sources)
			return nil, 0, 0, err
		case topped:
			limit, reserve, _ = mergeWriterBudget(e.cfg.Schema, grant.bytes, sources, coders, runBytes, finish)

			return sources, limit, reserve, nil
		case !grant.wait:
			closeMergeSources(sources)
			return nil, 0, 0, errMergeDeclined
		}

		// Dropped before queueing, so the wait holds none of what it was not granted.
		closeMergeSources(sources)
		clear(sources)

		if err := grant.regrant(ctx, need); err != nil {
			return nil, 0, 0, err
		}
	}
}

// Close flushes any buffered records to a part and closes the WAL. It does not stop a background
// loop — the owner ([storage.Storage]) does that before calling Close.
func (e *Engine) Close(ctx context.Context) (retErr error) {
	ctx = obs.WithShutdown(ctx)
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", e.cfg.Signal))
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
		readersDone(nil)
	}()
	e.head.clearReusable()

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
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.closePartReadersLocked()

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
