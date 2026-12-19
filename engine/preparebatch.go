package engine

import (
	"bytes"
	"context"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

const (
	minPreparedBatchSamples = 1
	maxPreparedBatchSamples = 4096
	maxPreparedBatches      = 8
	maxPreparedFrameBytes   = 4 << 20
)

var metricBatchPreparations = newBatchPreparations()

type batchPreparations struct {
	active chan struct{}
	free   chan *preparedBatch
}

func newBatchPreparations() *batchPreparations {
	return &batchPreparations{
		active: make(chan struct{}, maxPreparedBatches),
		free:   make(chan *preparedBatch, maxPreparedBatches),
	}
}

func (p *batchPreparations) acquire() *preparedBatch {
	select {
	case p.active <- struct{}{}:
	default:
		return nil
	}
	return p.take()
}

func (p *batchPreparations) acquireWaiting() *preparedBatch {
	p.active <- struct{}{}
	return p.take()
}

func (p *batchPreparations) take() *preparedBatch {
	select {
	case b := <-p.free:
		return b
	default:
		b := &preparedBatch{batch: newWALBatch()}
		return b
	}
}

func (e *Engine) preparationPool() *batchPreparations {
	if e.parallel != nil && e.parallel.preparations != nil {
		return e.parallel.preparations
	}
	return metricBatchPreparations
}

func (p *batchPreparations) release(b *preparedBatch) {
	b.memory.release()
	b.batch.reset()
	// An identity can be arbitrarily large; retain only bounded numeric/frame scratch.
	if b.batch.frames.Cap() > maxPreparedFrameBytes {
		b.batch.frames = bytes.Buffer{}
		b.batch.fw = wal.NewWriter(&b.batch.frames)
	}
	b.batch.frames.Reset()
	clear(b.batch.accs[:cap(b.batch.accs)])
	clear(b.snapshots[:cap(b.snapshots)])
	clear(b.next[:cap(b.next)])
	clear(b.created[:cap(b.created)])
	b.warm = false
	b.commit = preparedCommit{}
	b.lookup.reset()
	p.free <- b
	<-p.active
}

type preparedGroup struct {
	offset int
	count  int
	staged int
}

type preparedBatch struct {
	descriptorLineage                     uint64
	memory                                sampleArena
	batch                                 *walBatch
	positions                             []int
	groups                                []preparedGroup
	ts                                    []int64
	values                                []float64
	sf                                    []float64
	current                               int
	warm, encodedReturning, unlogged      bool
	snapshots                             []headSeriesState
	next                                  []sampleBuf
	created                               []*sampleBuf
	commit                                preparedCommit
	lookup                                diskSeriesLookup
	ownedIDs                              []signal.SeriesID
	ownerOrder                            []uint32
	materializeAt                         []int
	otherPendingBytes, otherPendingSeries int64
}

func (e *Engine) appendParallelPrepared(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(int) signal.Series, limits AppendLimits,
) (AppendResult, error) {
	preparations := e.preparationPool()
	p := preparations.acquireWaiting()
	defer preparations.release(p)
	if err := e.flushResidentHead(); err != nil {
		return AppendResult{}, err
	}
	p.unlogged = e.cfg.WAL == nil
	p.prepare(ids)
	res, err := e.appendPrepared(ids, ts, values, sf, materialize, limits, p)
	if err == nil {
		e.schedulePressureFlush()
	}
	return res, err
}

func (p *preparedBatch) prepare(ids []signal.SeriesID) {
	p.positions = resize(p.positions, len(ids))
	p.groups = p.groups[:0]
	p.ownedIDs = p.ownedIDs[:0]
	for i, id := range ids {
		k, ok := p.batch.pos[id]
		if !ok {
			k = len(p.groups)
			p.batch.pos[id] = k
			p.groups = append(p.groups, preparedGroup{staged: -1})
			p.ownedIDs = append(p.ownedIDs, id)
		}
		p.positions[i] = k
		p.groups[k].count++
	}
	var offset int
	for i := range p.groups {
		p.groups[i].offset = offset
		offset += p.groups[i].count
	}
	p.ts = resize(p.ts, len(ids))
	p.values = resize(p.values, len(ids))
	p.sf = resize(p.sf, len(ids))
	p.batch.order = resize(p.batch.order, len(p.groups))[:0]
	p.batch.accs = resize(p.batch.accs, len(p.groups))
	if !p.unlogged {
		p.batch.frames.Grow(len(ids)*32 + len(p.groups)*64)
	}
	p.materializeAt = resize(p.materializeAt, len(p.groups))
	for i := range p.materializeAt {
		p.materializeAt[i] = -1
	}
	p.otherPendingBytes, p.otherPendingSeries = 0, 0
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

//nolint:contextcheck,nolintlint // Append has no caller context; diagnostics use the engine lifetime.
func (e *Engine) appendPrepared(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(i int) signal.Series, limits AppendLimits,
	p *preparedBatch,
) (AppendResult, error) {
	p.encodedReturning = e.cfg.SeparateSeries && e.fixedHeadRotation()
	reason := "policy"
	if e.parallel != nil {
		res, outcome, why, err := e.retryPrepared(ids, ts, values, sf, materialize, limits, p)
		if outcome == preparedDone {
			e.cfg.Obs.Admission.PreparedResult(context.Background(), "parallel", why, res.Accepted)
			return res, err
		}
		reason = why
		if outcome == preparedWorkLimit {
			materialize = p.reuseMaterialization(ids, materialize)
		}
		p.resetPrepared(ids)
	}
	if e.parallel != nil && e.parallel.hooks != nil && e.parallel.hooks.ordered != nil {
		e.parallel.hooks.ordered(ids)
	}
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	res, err := e.appendPreparedLocked(ids, ts, values, sf, materialize, limits, p)
	e.cfg.Obs.Admission.PreparedResult(context.Background(), "ordered", reason, res.Accepted)
	return res, err
}

func (p *preparedBatch) reuseMaterialization(ids []signal.SeriesID, original func(int) signal.Series) func(int) signal.Series {
	var cached map[signal.SeriesID]signal.Series
	for group, i := range p.materializeAt {
		if i < 0 {
			continue
		}
		if cached == nil {
			cached = make(map[signal.SeriesID]signal.Series)
		}
		cached[ids[i]] = p.batch.accs[p.groups[group].staged].series
	}
	if len(cached) == 0 {
		return original
	}
	return func(i int) signal.Series {
		if s, ok := cached[ids[i]]; ok {
			return s
		}
		return original(i)
	}
}

func (e *Engine) appendPreparedLocked(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(i int) signal.Series, limits AppendLimits,
	p *preparedBatch,
) (AppendResult, error) {
	if err := e.flushResidentHeadLocked(); err != nil {
		return AppendResult{}, err
	}
	if err := e.preloadPreparedDiskSeriesLocked(ids, &p.lookup); err != nil {
		return AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()
	var res AppendResult
	err := e.mu.WithReaders(func() error {
		var err error
		res, err = e.stagePreparedBatch(ids, ts, values, sf, materialize, limits, p)
		return err
	})
	if err != nil {
		return AppendResult{}, err
	}
	p.batch.apply(e.head)
	return res, nil
}

func (e *Engine) stagePreparedBatch(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(i int) signal.Series, limits AppendLimits,
	p *preparedBatch,
) (AppendResult, error) {
	res := e.stagePreparedRows(ids, ts, values, sf, materialize, limits, p)
	if p.batch.empty() {
		return res, nil
	}
	if err := e.encodeWriteBatch(p.batch, false); err != nil {
		return AppendResult{}, err
	}
	return res, nil
}

func (e *Engine) stagePreparedRows(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(i int) signal.Series,
	limits AppendLimits, p *preparedBatch,
) AppendResult {
	p.descriptorLineage = e.seriesTable.membershipLineage()
	return p.stageRows(e.head, ids, ts, values, sf, e.cfg.OOOWindow, limits, materialize)
}

// stageRows reads warm series snapshots instead of the head. It needs a head for shared admission
// totals only when a capacity limit is active.
func (p *preparedBatch) stageRows(
	h *head, ids []signal.SeriesID, ts []int64, values, sf []float64, oooWindow int64,
	limits AppendLimits, materialize func(int) signal.Series,
) AppendResult {
	var bi int
	mat := func() signal.Series { return materialize(bi) }
	var res AppendResult
	for i, id := range ids {
		bi = i
		limits.selectCounterStart(i)
		w := float64(1)
		if sf != nil {
			w = sf[i]
		}
		p.current = p.positions[i]
		res = res.with(p.admit(h, id, ts[i], values[i], w, oooWindow, limits, mat))
	}
	return res
}

func (p *preparedBatch) admit(
	h *head, id signal.SeriesID, ts int64, value, sf float64, oooWindow int64, limits AppendLimits,
	materialize func() signal.Series,
) admitOutcome {
	if limits.EnforceMinTimestamp && ts < limits.MinTimestamp {
		return rejectRetention
	}
	g := &p.groups[p.current]
	b := p.batch
	k := g.staged
	var state headSeriesState
	var newest int64
	var seen bool
	if k >= 0 {
		newest, seen = b.accs[k].admissionNewest(), true
	} else {
		state = p.seriesState(h, id)
		newest, seen = state.newest, state.seen
	}
	if oooWindow > 0 && seen && ts < newest-oooWindow {
		return rejectOOO
	}
	zero := limits.restartZero(ts, value, newest, seen)
	if limits.MaxInFlightBytes > 0 && !limits.hasSampleRoom(h.inFlightBytes()+p.otherPendingBytes+int64(b.samples)*SampleBytes, zero) {
		return rejectBytes
	}
	if k >= 0 {
		b.addWithReset(k, zero, ts, value, sf)
		return admitted
	}
	acc := walSeriesAcc{
		buffer: state.buffer, priorNewest: newest, hadNewest: seen,
		identityRef: state.ref, knownRef: state.known, historical: state.historical,
	}
	acc.isNew = !state.hasBuffer()
	if acc.isNew && !acc.knownRef {
		if !state.historical && limits.MaxSeries > 0 && h.cardinality()+p.otherPendingSeries+int64(b.registered) >= limits.MaxSeries {
			return rejectCardinality
		}
		acc.register, acc.series = true, materialize()
		acc.encodedHead = p.encodedReturning && state.historical
		if acc.encodedHead && state.descriptorLineage == p.descriptorLineage {
			acc.descriptorLineage = state.descriptorLineage
			acc.descriptorRef = acc.descriptorLineage != 0
		}
	}
	if acc.isNew && acc.knownRef && p.encodedReturning && state.descriptorLineage != 0 && state.descriptorLineage == p.descriptorLineage {
		acc.descriptorRef = true
	}
	k = len(b.order)
	b.order = append(b.order, id)
	g.staged = k
	end := g.offset + g.count
	acc.ts = p.ts[g.offset:g.offset:end]
	acc.values = p.values[g.offset:g.offset:end]
	acc.sf = p.sf[g.offset:g.offset:end]
	b.accs[k] = acc
	if acc.register && !acc.historical {
		b.registered++
	}
	b.relog = b.relog || (acc.isNew && !acc.register && !acc.descriptorRef)
	b.addWithReset(k, zero, ts, value, sf)
	return admitted
}

func (p *preparedBatch) seriesState(h *head, id signal.SeriesID) headSeriesState {
	if p.warm {
		return p.snapshots[p.current]
	}
	return h.seriesState(id)
}

func (p *preparedBatch) resetPrepared(ids []signal.SeriesID) {
	p.batch.reset()
	p.warm = false
	clear(p.next)
	clear(p.created)
	clear(p.snapshots)
	p.lookup.reset()
	p.prepare(ids)
}

//nolint:contextcheck,nolintlint // Append has no caller context; diagnostics use the engine lifetime.
func (e *Engine) recordPreparedAttempt(outcome preparedOutcome, err error) {
	reason := outcome.reason()
	if err != nil {
		reason = "error"
	}
	e.cfg.Obs.Admission.PreparedAttempt(context.Background(), reason)
}
