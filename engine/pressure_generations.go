package engine

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/partid"
	"github.com/oteldb/storage/signal"
)

type headBuildInput struct {
	names       *partid.Sequence
	index       *series.Index
	frozen      *head
	following   *pressureGeneration
	registry    *retainedGenerationRegistry
	proofs      descriptorProofs
	retain      func([]*part)
	seriesCount int
}

type pressureGeneration struct {
	mergeNames      *partid.Sequence
	names           *partid.Sequence
	prefixFloor     string
	started         time.Time
	atFront         time.Time
	readyAt         time.Time
	head            *head
	registry        *retainedGenerationRegistry
	sampleRefs      []uint32
	epoch           uint64
	sequence        int
	term            uint64
	parts           []*part
	rows            int
	building, ready bool
	paired          *pressureGeneration
	triedPair       bool
}

type generationResult struct {
	generation *pressureGeneration
	paired     *pressureGeneration
	finishedAt time.Time
	parts      []*part
	rows       int
	err        error
}

func (e *Engine) twoPressureGenerations() bool {
	return e.cfg.PressureGenerations == 2 && e.pressurePipelineEnabled()
}

func (e *Engine) residentHeadTarget() int64 {
	if e.cfg.ResidentHeadTarget != nil {
		return e.cfg.ResidentHeadTarget()
	}
	return e.cfg.ResidentHeadBytes
}

func (e *Engine) pressureRotationBytes() int64 {
	limit := max(e.residentHeadTarget()/2, 1)
	if e.fixedHeadRotation() {
		return min(limit, e.cfg.HeadRotationBytes)
	}
	return limit
}

// headPressureLocked caps both aggregate ownership and the active generation.
func (e *Engine) headPressureLocked(used int64) bool {
	if used >= e.residentHeadTarget() {
		return true
	}
	return e.head.bytes > 0 && e.fixedHeadRotation() && (e.cfg.Term == nil || e.term() != 0) &&
		e.activeRotationReachedLocked()
}

func (e *Engine) fixedHeadRotation() bool {
	return e.cfg.HeadRotationBytes > 0 && e.twoPressureGenerations()
}

// freezePressureGenerationLocked seals before transferring ownership, so seal failure leaves active state intact.
func (e *Engine) freezePressureGenerationLocked(ctx context.Context) error {
	if err := e.establishTenureLocked(ctx); err != nil {
		return err
	}
	if err := e.checkDiskAdmissionLocked(); err != nil {
		return err
	}
	if err := e.fenceLocked(); err != nil {
		return err
	}
	term := e.term()
	if err := e.tenureLocked(term); err != nil {
		return err
	}
	epoch := e.flushedEpoch + 1
	sequence := -1
	if e.cfg.WAL != nil {
		epoch = max(epoch, e.cfg.WAL.Epoch())
		if err := e.mu.WithReaders(func() (err error) {
			sequence, err = e.cfg.WAL.Seal(epoch + 1)
			return err
		}); err != nil {
			return errors.Wrap(err, "seal wal")
		}
	} else if n := len(e.pressureGenerations); n > 0 {
		// With no segment to advance the epoch, account for a frozen generation still building.
		epoch = max(epoch, e.pressureGenerations[n-1].epoch+1)
	}
	h := e.head
	h.replicaTrim.clear()
	h.replicaTrim.dirty = true
	frozen := newHeadWithContexts(e.cfg.SeriesContexts, e.cfg.SeriesTemplates)
	registry := e.freezeGenerationRegistry(frozen)
	refs := h.sampleRefs
	if h.samples == nil && registry == nil {
		frozen.snapshotBytes += memsize.Slice(refs)
	}
	frozen.samples, frozen.memory, frozen.buffers = h.samples, h.memory, h.buffers
	frozen.bytes, frozen.since = h.bytes, h.since
	frozen.primaryCovered, h.primaryCovered = h.primaryCovered, primaryReplicaCoverage{}
	h.replicaSlabs = replicaBatchSlabs{}
	frozen.bufferedMin, frozen.bufferedKnown, frozen.newest = h.bufferedMin, h.bufferedKnown, h.newest
	frozen.frozen, h.frozen = h.frozen, frozen
	h.memory, h.buffers = sampleArena{}, headBuffers{}
	if frozen.buffers.columns != nil {
		h.buffers.columns = new(headColumns)
	}
	if h.samples != nil {
		h.samples = make(map[signal.SeriesID]*sampleBuf)
	}
	if h.sampleRefs != nil {
		h.sampleRefs = []uint32{}
	}
	h.detachedBytes += h.bytes
	h.bytes, h.since, h.bufferedKnown = 0, time.Time{}, false
	h.detachedKnown = false
	mergeNames := partid.NewSequence()
	g := &pressureGeneration{
		mergeNames: mergeNames, names: partid.NewSequence(), started: time.Now(),
		head: frozen, registry: registry, sampleRefs: refs, epoch: epoch, sequence: sequence, term: term,
	}
	floor, _ := g.names.Next()
	g.prefixFloor = e.cfg.Prefix + "/" + floor.String()
	e.pressureGenerations = append(e.pressureGenerations, g)
	e.updateGenerationBuffersLocked()
	e.notifyPressureRotation()
	return nil
}

func (e *Engine) updateGenerationBuffersLocked() {
	e.head.detachedMin, e.head.detachedKnown = maxInt64, len(e.pressureGenerations) > 0
	for _, g := range e.pressureGenerations {
		e.head.detachedKnown = e.head.detachedKnown && g.head.bufferedKnown
		e.head.detachedMin = min(e.head.detachedMin, g.head.bufferedMin)
	}
	if len(e.pressureGenerations) > 0 {
		g := e.pressureGenerations[0]
		if g.atFront.IsZero() {
			g.atFront = time.Now()
		}
	}
}

// runPressureGenerations owns flushRun and the lifecycle read lease throughout every worker's lifetime.
func (e *Engine) runPressureGenerations(ctx context.Context, force bool) (rows int, written int64, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pressureMode := !force
	wake := e.generationWake()
	results := make(chan generationResult, 2)
	running := 0
	var warming *retiredWatermarks
	var warmedAt time.Time
	defer func() {
		cancel()
		e.joinPressureWorkers(results, running, warming)
		if err != nil && e.cfg.Term != nil {
			e.reattachPressureGenerations(ctx)
		}
	}()
	for {
		if err == nil {
			started, froze, startErr := e.startGenerationBuilds(ctx, force, pressureMode, results)
			running += started
			force = force && !froze
			err = startErr
		}
		if err == nil && warming == nil {
			var n int
			var bytes int64
			n, bytes, warming, err = e.publishReadyGenerations(ctx, warmedAt)
			rows += n
			written += bytes
		}
		if running == 0 && warming == nil {
			if stopErr := errors.Join(err, ctx.Err()); stopErr != nil {
				return rows, written, stopErr
			}
			e.mu.RLock()
			more := e.generationRotationNeededLocked(force, pressureMode)
			e.mu.RUnlock()
			if !more {
				e.reclaimRetired(ctx)
				return rows, written, nil
			}
			continue
		}
		if err != nil {
			cancel()
		}
		select {
		case r := <-results:
			running--
			e.finishGenerationBuild(r)
			if err == nil {
				err = r.err
			}
		case <-wake:
		case <-warming.completionSignal():
			warmedAt = warming.finishedAt
			warming = nil
		case <-ctx.Done():
			if err == nil {
				err = ctx.Err()
			}
			return rows, written, err
		}
	}
}

func (e *Engine) joinPressureWorkers(results <-chan generationResult, running int, warming *retiredWatermarks) {
	for range running {
		e.finishGenerationBuild(<-results)
	}
	if warming != nil {
		<-warming.done
	}
}

func (e *Engine) startGenerationBuilds(
	ctx context.Context, force, pressureMode bool, results chan<- generationResult,
) (started int, froze bool, err error) {
	start := time.Now()
	defer func() {
		if froze {
			e.cfg.Obs.Flush.HeadPhase(ctx, generationRotationPhase(ctx, force), time.Since(start))
		}
	}()
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if e.commitOwnedRotation() {
		return e.startCommitOwnedGenerationBuilds(ctx, force, pressureMode, results)
	}
	e.mu.RLock()
	needed := len(e.pressureGenerations) < 2 && e.generationRotationNeededLocked(force, pressureMode)
	for _, g := range e.pressureGenerations {
		needed = needed || !g.building && !g.ready
	}
	e.mu.RUnlock()
	if !needed {
		return 0, false, nil
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if len(e.pressureGenerations) < 2 && e.generationRotationNeededLocked(force, pressureMode) {
		if err := e.freezePressureGenerationLocked(ctx); err != nil {
			return 0, false, err
		}
		froze = true
	}
	if err == nil {
		started = e.launchGenerationBuildsLocked(ctx, results)
	}

	return started, froze, err
}

// commitOwnedRotation uses the shared append pipeline's commit owner.
func (e *Engine) commitOwnedRotation() bool {
	return e.parallel != nil && e.twoPressureGenerations() && e.cfg.Term == nil && e.cfg.WriterID == ""
}

func (e *Engine) startCommitOwnedGenerationBuilds(ctx context.Context, force, pressureMode bool,
	results chan<- generationResult,
) (int, bool, error) {
	e.mu.RLock()
	rotate := len(e.pressureGenerations) < 2 && e.generationRotationNeededLocked(force, pressureMode)
	needsBuilder := false
	for _, g := range e.pressureGenerations {
		needsBuilder = needsBuilder || !g.building && !g.ready
	}
	e.mu.RUnlock()
	if !rotate && !needsBuilder {
		return 0, false, nil
	}
	var froze bool
	if rotate {
		var err error
		froze, err = e.rotateWithCommitOwner(ctx, force, pressureMode)
		if err != nil {
			return 0, false, err
		}
	}
	e.mu.LockState()
	defer e.mu.UnlockState()
	return e.launchGenerationBuildsLocked(ctx, results), froze, ctx.Err()
}

func (e *Engine) rotateWithCommitOwner(ctx context.Context, force, pressureMode bool) (bool, error) {
	// Lifetime stays pinned, while the narrower generation gate prevents new
	// preparations and drains the old ones through publication before WAL seal.
	e.mu.RLockWriter()
	defer e.mu.RUnlockWriter()
	ph := e.parallel
	ph.generation.Lock()
	defer ph.generation.Unlock()
	var froze bool
	err := ph.commits.control(func() (err error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.mu.Publish(func() {
			if len(e.pressureGenerations) < 2 && e.generationRotationNeededLocked(force, pressureMode) {
				err = e.freezePressureGenerationLocked(ctx)
				froze = err == nil
			}
		})
		return err
	})
	return froze, err
}

func (e *Engine) launchGenerationBuildsLocked(ctx context.Context, results chan<- generationResult) (started int) {
	if ctx.Err() != nil {
		return 0
	}
	if e.tryBuildGenerationPairLocked(ctx, results) {
		return 1
	}
	for _, g := range e.pressureGenerations {
		if g.building || g.ready {
			continue
		}
		g.building = true
		started++
		go func() {
			start := time.Now()
			e.cfg.Obs.Flush.HeadPhase(ctx, "generation_build_dispatch", start.Sub(g.started))
			if e.pressure.beforeBuild != nil {
				e.pressure.beforeBuild(g.epoch)
			}
			r := e.buildFrozenGeneration(ctx, g)
			r.finishedAt = time.Now()
			e.cfg.Obs.Flush.HeadPhase(ctx, "generation_build", r.finishedAt.Sub(start))
			results <- r
		}()
	}
	return started
}

func (e *Engine) publishReadyGenerations(
	ctx context.Context, warmedAt time.Time,
) (rows int, written int64, warming *retiredWatermarks, err error) {
	for len(e.pressureGenerations) > 0 && e.pressureGenerations[0].ready {
		g := e.pressureGenerations[0]
		n, bytes := g.rows, partsBytes(g.parts)
		e.recordGenerationReadyWait(ctx, g, warmedAt)
		warming, err = e.publishPressureGeneration(ctx, g)
		if len(e.pressureGenerations) == 0 || e.pressureGenerations[0] != g {
			rows += n
			written += bytes
			if err == nil {
				e.cfg.Obs.Flush.Record(ctx, metricSignal, time.Since(g.started), int64(n), bytes)
			}
		}
		if err != nil || warming != nil {
			return rows, written, warming, err
		}
	}
	return rows, written, nil, nil
}

func generationPartBytes(parts []*part) int64 {
	var n int64
	for _, p := range parts {
		n += p.reader.ResidentBytes() + p.idBloom.Load().sizeBytes() + memsize.Of[part]() + 2*memsize.Of[*part]()
		n += memsize.Slice(p.index.ids) + memsize.Slice(p.index.starts)
		if p.index.paged != nil {
			n += memsize.Slice(p.index.paged.packedRows.dir)
		}
	}
	return n
}

func (e *Engine) finishGenerationBuild(r generationResult) {
	e.mu.LockState()
	defer e.mu.UnlockState()
	g := r.generation
	g.building = false
	if r.err != nil || r.paired != nil && r.parts == nil {
		closePartReaders(r.parts)
		g.head.buildRetained = 0
		if r.paired != nil {
			r.paired.building = false
		}
		return
	}
	g.paired = r.paired
	g.parts, g.rows, g.ready = r.parts, r.rows, true
	g.readyAt = r.finishedAt
}

func (e *Engine) publishPressureGeneration(ctx context.Context, g *pressureGeneration) (*retiredWatermarks, error) {
	rememberPublished := e.mayDeferWatermarkWarmup(g)
	last := g
	count := 1
	if g.paired != nil {
		last, count = g.paired, 2
	}
	if g.registry == nil && !rememberPublished {
		if err := e.rememberPublishingWatermarks(ctx, e.pressureGenerations[:count]); err != nil {
			return nil, err
		}
	}
	var released [2]retiredSampleStorage
	retired := false
	var catalogAt time.Time
	var catalogDuration time.Duration
	var refresh *retiredWatermarks
	lockStart := time.Now()
	e.mu.Lock()
	lockDuration := time.Since(lockStart)
	defer func() {
		e.mu.Unlock()
		for i := range count {
			released[i].release()
		}
		e.cfg.Obs.Flush.HeadPhase(ctx, "publication_lock_wait", lockDuration)
		if catalogDuration > 0 {
			e.cfg.Obs.Flush.HeadPhase(ctx, "publication_catalog", catalogDuration)
		}
		if retired {
			e.notifyPressureProgress()
			if !catalogAt.IsZero() {
				e.cfg.Obs.Flush.HeadPhase(ctx, "catalog_to_retired", time.Since(catalogAt))
			}
		}
		if refresh != nil {
			go e.refreshRetiredWatermarks(context.WithoutCancel(ctx), refresh)
		}
	}()
	if err := e.fenceLocked(); err != nil {
		return nil, err
	}
	if err := e.tenureLocked(g.term); err != nil {
		return nil, err
	}
	next := e.parts
	for _, p := range g.parts {
		next = appendPart(next, p)
	}
	e.sortPressureParts(next)
	epoch := max(last.epoch, e.flushedEpoch)
	catalogStart := time.Now()
	err := e.commitIndexLocked(ctx, next, epoch, g.term, nil)
	catalogDuration = time.Since(catalogStart)
	if err == nil {
		catalogAt = time.Now()
		e.cfg.Obs.Flush.HeadPhase(ctx, "frozen_to_published", catalogAt.Sub(g.started))
		e.confirmRetainedRegistry(g.registry)
	}
	if rememberPublished {
		refresh = e.finishGenerationWatermarks(ctx, g.head, err == nil)
	}
	// Keep ambiguous candidates queryable and retain WAL exactly as the single-generation path does.
	e.parts, e.flushedEpoch = next, epoch
	for i, generation := range e.pressureGenerations[:count] {
		released[i] = e.retirePublishedGenerationLocked(generation)
	}
	clear(e.pressureGenerations[:count])
	e.pressureGenerations = e.pressureGenerations[count:]
	e.updateGenerationBuffersLocked()
	retired = true
	if err == nil {
		err = e.checkpointLocked(last.sequence)
	}
	return refresh, err
}

func (e *Engine) rememberPublishingWatermarks(ctx context.Context, generations []*pressureGeneration) error {
	start := time.Now()
	for _, generation := range generations {
		if err := e.rememberGenerationWatermarks(ctx, generation.head); err != nil {
			return err
		}
	}
	e.cfg.Obs.Flush.HeadPhase(ctx, "publication_watermarks", time.Since(start))
	return nil
}

type retiredSampleStorage struct {
	arena   sampleArena
	columns *headColumns
}

func (s *retiredSampleStorage) release() {
	s.arena.release()
	s.columns.recycle()
}

func (e *Engine) retirePublishedGenerationLocked(g *pressureGeneration) retiredSampleStorage {
	if e.recentEnabled() {
		e.populateRecent(g.sampleEntries())
	}
	e.head.detachedBytes -= g.head.bytes
	for owner := e.head; owner.frozen != nil; owner = owner.frozen {
		if owner.frozen == g.head {
			owner.frozen = g.head.frozen
			break
		}
	}
	released := retiredSampleStorage{arena: g.head.memory, columns: g.head.buffers.columns}
	g.head.memory = sampleArena{}
	g.head.buffers = headBuffers{}
	g.head.buildRetained = 0
	g.head.samples, g.head.frozen = nil, nil
	g.head, g.parts, g.paired, g.registry, g.sampleRefs = nil, nil, nil, nil, nil
	return released
}

// A failed clustered build may outlive its ownership. Restore every unpublished
// generation before a replica refresh or a later tenure tries to drain the head.
func (e *Engine) reattachPressureGenerations(ctx context.Context) {
	e.mu.Lock()
	head := e.head
	ordinal := head.samples == nil
	if ordinal {
		// The rollback merge can reuse its map implementation without keeping maps on the write path.
		head.samples = maps.Collect(head.sampleEntries())
	}
	for _, g := range slices.Backward(e.pressureGenerations) {
		e.retireLocked(g.parts)
		detached := g.head.samples
		if ordinal {
			detached = maps.Collect(g.sampleEntries())
		}
		head.frozen, head.frozenMemory = g.head, g.head.memory
		if g.registry != nil {
			// A retained generation already shares the active registry. Newer whole-registry
			// rotations are restored first, so that registry is active again by this point.
			head.frozen = nil
		}
		head.detachedMin, head.detachedKnown = g.head.bufferedMin, g.head.bufferedKnown
		head.reattach(detached, g.head.bytes, g.head.since)
	}
	if ordinal {
		head.samples = nil
	}
	clear(e.pressureGenerations)
	e.pressureGenerations = nil
	e.identityOrder.reset()
	e.updateGenerationBuffersLocked()
	e.mu.Unlock()
	e.notifyPressureProgress()
	e.notifyPressureRotation()
	e.reclaimRetired(context.WithoutCancel(ctx))
}

func (e *Engine) releasePressureGenerationsLocked() {
	for _, g := range e.pressureGenerations {
		closePartReaders(g.parts)
		g.head.memory.release()
		g.head.buffers.columns.recycle()
		g.head.samples, g.head.frozen = nil, nil
		g.head, g.parts, g.registry = nil, nil, nil
	}
	clear(e.pressureGenerations)
	e.pressureGenerations = nil
}

func (e *Engine) generationRotationNeededLocked(force, pressureMode bool) bool {
	if e.head.bytes == 0 {
		return false
	}
	if force {
		return true
	}
	if !pressureMode {
		return false
	}
	if e.activeRotationReachedLocked() {
		return true
	}
	if e.fixedHeadRotation() || len(e.pressureGenerations) != 1 || e.pressureGenerations[0].ready {
		return false
	}
	active := e.head.ownedIdentityBytes() + e.head.bytes
	used := e.head.residentIdentityBytes() + e.head.inFlightBytes() + e.pendingPressureBytes()
	return secondPressureRotationNeeded(active, used, e.residentHeadTarget())
}

func secondPressureRotationNeeded(active, used, limit int64) bool {
	return active >= max(limit/4, 1) && used >= limit-limit/8
}

func (e *Engine) buildFrozenGeneration(ctx context.Context, g *pressureGeneration) generationResult {
	active := e.pressure.generationBuilds.Add(1)
	defer e.pressure.generationBuilds.Add(-1)
	e.cfg.Obs.Flush.GenerationStarted(ctx, metricSignal, active > 1)
	input := &headBuildInput{
		names: g.names, index: g.head.series, frozen: g.head, proofs: g.head.descriptorProofs, seriesCount: g.sampleSeriesCount(),
		retain: func(parts []*part) {
			e.mu.LockState()
			g.head.buildRetained = generationPartBytes(parts)
			e.mu.UnlockState()
		},
	}
	if r := g.registry; r != nil {
		input.index, input.proofs, input.registry = r.index, r.proofs, r
	}
	parts, rows, err := e.streamHead(ctx, g.head.samples, input)
	if err == nil && e.cfg.ReplicaBatchCoverage {
		e.writeReplicaFlushCoverage(ctx, g, parts, rows)
	}
	if err == nil && g.registry != nil {
		g.registry.buildProof()
		e.cfg.Obs.Flush.HeadPhase(ctx, "retained_registry_generation", 0)
	}
	return generationResult{generation: g, parts: parts, rows: rows, err: err}
}

func (e *Engine) generationWake() <-chan struct{} {
	e.pressure.mu.Lock()
	defer e.pressure.mu.Unlock()
	if e.pressure.wake == nil {
		e.pressure.wake = make(chan struct{}, 1)
	}
	return e.pressure.wake
}
