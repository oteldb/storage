package engine

import (
	"bytes"
	"context"

	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type primaryPreparation struct {
	ids  []signal.SeriesID
	runs []primaryRun
	seen map[signal.SeriesID]signal.Series
}

var (
	primaryPreparations = make(chan struct{}, maxPreparedBatches)
	freePrimary         = make(chan *primaryPreparation, maxPreparedBatches)
)

func takePrimaryPreparation() *primaryPreparation {
	select {
	case p := <-freePrimary:
		return p
	default:
		return &primaryPreparation{seen: make(map[signal.SeriesID]signal.Series)}
	}
}

func releasePrimaryPreparation(p *primaryPreparation) {
	if len(p.seen) <= maxPreparedBatchSamples && cap(p.runs) <= 2*maxPreparedBatchSamples &&
		cap(p.ids) <= 2*maxPreparedBatchSamples {
		clear(p.runs)
		clear(p.seen)
		p.runs, p.ids = p.runs[:0], p.ids[:0]
		freePrimary <- p
	}
	<-primaryPreparations
}

type primaryRun struct {
	id              signal.SeriesID
	series          signal.Series
	ts              []int64
	values, weights []float64
	counterStart    int64
	point           *PrimaryMetricPoint
	described       bool
}

// ApplyPrimary admits samples on the shard primary and returns self-contained WAL frames
// carrying the accepted set for replication. A payload that fails to decode or log applies nothing.
func (e *Engine) ApplyPrimary(data []byte, limits AppendLimits) (accepted []byte, result AppendResult, err error) {
	return e.applyPrimary(context.Background(), data, limits, nil, true)
}

// ApplyPrimaryTagged is [Engine.ApplyPrimary] with a tag assigned in commit order.
func (e *Engine) ApplyPrimaryTagged(ctx context.Context, data []byte, limits AppendLimits) ([]byte, AppendResult, replbatch.Tag, error) {
	var tag replbatch.Tag
	accepted, result, err := e.applyPrimary(ctx, data, limits, &tag, true)
	return accepted, result, tag, err
}

// ApplyPrimaryLocal admits a primary write with no secondary recipients.
func (e *Engine) ApplyPrimaryLocal(ctx context.Context, data []byte, limits AppendLimits) (AppendResult, error) {
	_, result, err := e.applyPrimary(ctx, data, limits, nil, false)
	return result, err
}

func (e *Engine) applyPrimary(ctx context.Context, data []byte, limits AppendLimits, tag *replbatch.Tag, wire bool,
) (accepted []byte, result AppendResult, err error) {
	defer func() {
		if err == nil && result.Accepted > 0 {
			e.schedulePressureFlush()
		}
	}()
	if err := e.preparePrimaryWrite(ctx); err != nil {
		return nil, AppendResult{}, err
	}

	if !e.mu.TryLockWriter() {
		if len(data) <= maxPreparedFrameBytes {
			select {
			case primaryPreparations <- struct{}{}:
				p := takePrimaryPreparation()
				defer releasePrimaryPreparation(p)
				return e.applyPreparedPrimary(ctx, data, limits, p, tag, wire)
			default:
			}
		}
		e.mu.LockWriter()
	}
	defer e.mu.UnlockWriter()
	return e.applyPrimaryLocked(ctx, limits, tag, wire, func(add func(primaryRun)) error {
		register := e.preloadOneDiskSeriesLocked
		if e.uses64BitMetricIDs() {
			register = func(signal.SeriesID) error { return nil }
		}
		return replayPrimary(data, make(map[signal.SeriesID]signal.Series), register, add)
	})
}

func (e *Engine) preparePrimaryWrite(ctx context.Context) error {
	if err := e.refuseWrite(); err != nil {
		return err
	}
	if e.uses64BitMetricIDs() {
		if err := e.prepareAssignedPrimary(ctx); err != nil {
			return err
		}
	}
	return e.flushResidentHead()
}

func (e *Engine) applyPreparedPrimary(ctx context.Context, data []byte, limits AppendLimits, p *primaryPreparation,
	tag *replbatch.Tag, wire bool,
) ([]byte, AppendResult, error) {
	if err := replayPrimary(data, p.seen, func(id signal.SeriesID) error {
		if e.cfg.DiskSeries && !e.uses64BitMetricIDs() {
			p.ids = append(p.ids, id)
		}
		return nil
	}, func(run primaryRun) {
		p.runs = append(p.runs, run)
	}); err != nil {
		return nil, AppendResult{}, err
	}

	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	return e.applyPrimaryLocked(ctx, limits, tag, wire, func(add func(primaryRun)) error {
		if len(p.ids) != 0 {
			if err := e.preloadDiskSeriesLocked(p.ids); err != nil {
				return err
			}
		}
		for i := range p.runs {
			add(p.runs[i])
		}
		return nil
	})
}

func (e *Engine) applyPrimaryLocked(ctx context.Context, limits AppendLimits, tag *replbatch.Tag, wire bool,
	stage func(func(primaryRun)) error,
) ([]byte, AppendResult, error) {
	if err := e.flushResidentHeadLocked(); err != nil {
		return nil, AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()
	term := e.term()

	batch := e.walB
	defer batch.reset()
	if e.uses64BitMetricIDs() {
		if err := e.checkAssignedTenure(term); err != nil {
			return nil, AppendResult{}, err
		}
		if err := e.checkDiskAdmissionLocked(); err != nil {
			return nil, AppendResult{}, err
		}
		limits = e.assignedOverflowLimits(ctx, limits)
	} else {
		limits = e.diskOverflowLimits(limits, batch, true)
	}
	result, err := e.stagePrimaryRuns(ctx, batch, limits, stage)
	if err != nil {
		return nil, AppendResult{}, err
	}

	if wire || e.cfg.WAL != nil {
		err = e.flushPrimaryWALLocked(ctx, batch, wire)
	} else {
		err = e.flushWALLocked(false)
	}
	if err != nil {
		return nil, AppendResult{}, err
	}
	if e.uses64BitMetricIDs() {
		if err := e.checkAssignedTenure(term); err != nil {
			return nil, AppendResult{}, err
		}
	}
	batch.apply(e.head)
	if tag != nil && result.Accepted > 0 && e.term() == term {
		*tag = e.primaryBatches.Next(term)
		if e.cfg.ReplicaBatchCoverage && e.twoPressureGenerations() && tag.Term != 0 {
			e.head.primaryCovered.record(*tag, batch.frames.Bytes(), result.Accepted)
		}
	}
	if !wire {
		return nil, result, nil
	}
	return bytes.Clone(batch.frames.Bytes()), result, nil
}

func (e *Engine) stagePrimaryRuns(ctx context.Context, batch *walBatch, limits AppendLimits,
	stage func(func(primaryRun)) error,
) (AppendResult, error) {
	var result AppendResult
	var raw []byte
	var stageErr error
	if err := stage(func(run primaryRun) {
		if stageErr != nil {
			return
		}
		var ref walAdmissionRef
		materialize := func() signal.Series {
			if p := run.point; p != nil {
				return p.Source.Series(p.Point)
			}
			return run.series
		}
		if e.uses64BitMetricIDs() {
			if p := run.point; p != nil {
				raw = p.Source.AppendCanonical(raw[:0], p.Point)
			} else {
				raw = run.series.AppendHashInput(raw[:0])
			}
			run.id, ref, stageErr = e.resolvePrimaryAssigned(ctx, run, raw)
			if stageErr != nil {
				return
			}
		}

		for i, ts := range run.ts {
			weight := 1.0
			if run.weights != nil {
				weight = run.weights[i]
			}
			limits.counterStart = 0
			if i == 0 {
				limits.counterStart = run.counterStart
			}
			result = result.with(batch.admitWithRef(e.head, run.id, ref, ts, run.values[i], weight, e.cfg.OOOWindow, limits, materialize))
			// The first row can create the accumulator, invalidating a resident-only lookup.
			ref = walAdmissionRef{}
		}
	}); err != nil {
		return AppendResult{}, err
	}

	if stageErr != nil {
		return AppendResult{}, stageErr
	}

	return result, nil
}

func replayPrimary(
	data []byte, byID map[signal.SeriesID]signal.Series, register func(signal.SeriesID) error, add func(primaryRun),
) error {
	var hint struct {
		id               signal.SeriesID
		start, timestamp int64
	}
	admit := func(id signal.SeriesID, ts []int64, values, weights []float64) {
		if len(ts) == 0 {
			return // A counter-start hint applies to the next sample, not the next frame.
		}
		series, described := byID[id]
		run := primaryRun{id: id, series: series, described: described, ts: ts, values: values, weights: weights}
		if hint.start != 0 {
			if hint.id == id && hint.timestamp == ts[0] {
				run.counterStart = hint.start
			}
			hint.start = 0
		}
		add(run)
	}
	return wal.Replay(data, wal.Handlers{
		OnCounterStart: func(id signal.SeriesID, start, timestamp int64) error {
			hint.id, hint.start, hint.timestamp = id, start, timestamp
			return nil
		},
		OnSeries: func(id signal.SeriesID, s signal.Series) error {
			if err := register(id); err != nil {
				return err
			}
			byID[id] = s
			return nil
		},
		OnSamples: func(id signal.SeriesID, ts []int64, values []float64) error {
			admit(id, ts, values, nil)
			return nil
		},
		OnSamplesSF: func(id signal.SeriesID, ts []int64, values, sf []float64) error {
			admit(id, ts, values, sf)
			return nil
		},
	})
}
