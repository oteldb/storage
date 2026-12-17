package engine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func (e *Engine) applyAssignedReplica(ctx context.Context, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if !e.assignedReady.Load() {
		return errors.Wrap(bucketindex.ErrFenced, "assigned metric catalog is not loaded")
	}
	if err := e.flushResidentHead(); err != nil {
		return err
	}
	p := takeReplicaPreparation()
	if p == nil {
		p = &replicaPreparation{byID: make(map[signal.SeriesID]int)}
	} else {
		defer releaseReplicaPreparation(p)
	}
	if err := p.prepareAssigned(data); err != nil {
		return err
	}
	tag, tagged := replbatch.FromContext(ctx)
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.fenceLocked(); err != nil {
		return err
	}
	if e.cfg.Term != nil && (!tagged || tag.Term < max(e.generation.Term, e.term(), e.assignedReplicaTerm)) {
		return errors.Wrap(bucketindex.ErrSuperseded, "stale assigned metric replica write")
	}
	if err := e.flushResidentHeadLocked(); err != nil {
		return err
	}
	defer e.clearDiskPendingLocked()
	return e.applyPreparedAssignedReplica(ctx, p, tag.Term)
}

func (e *Engine) applyPreparedAssignedReplica(ctx context.Context, p *replicaPreparation, term uint64) error {
	defer e.walB.reset()
	e.preloadAuthoritativeSeriesBatchLocked(p.ids)
	var raw []byte
	for _, run := range p.runs {
		s := p.descriptors[run.descriptor-1]
		raw = s.AppendHashInput(raw[:0])
		if err := e.checkAssignedBinding(ctx, signal.MetricSeriesID(run.id.Lo), s, raw); err != nil {
			return err
		}
		e.noteAssignedAlias(signal.MetricFingerprint(raw), signal.MetricSeriesID(run.id.Lo))
		if err := e.stageReplicaRun(run.id, s, true, run.ts, run.values, run.weights); err != nil {
			return err
		}
	}
	e.walB.apply(e.head)
	e.assignedReplicaTerm = max(e.assignedReplicaTerm, term)
	return nil
}

func (p *replicaPreparation) prepareAssigned(data []byte) error {
	legacy := errors.Wrap(wal.ErrCorrupt, "legacy metric frame on assigned replica path")
	return wal.Replay(data, wal.Handlers{
		OnSeries:              func(signal.SeriesID, signal.Series) error { return legacy },
		OnSamples:             func(signal.SeriesID, []int64, []float64) error { return legacy },
		OnSamplesSF:           func(signal.SeriesID, []int64, []float64, []float64) error { return legacy },
		OnDescriptorReference: func(signal.SeriesID) error { return legacy },
		OnMetricRegistration: func(id signal.MetricSeriesID, s signal.Series) error {
			key := assignedKey(id)
			if i := p.byID[key]; i != 0 {
				if !p.descriptors[i-1].Equal(s) {
					return errors.Wrap(wal.ErrCorrupt, "conflicting assigned metric registrations in replica batch")
				}
				return nil
			}
			p.ids = append(p.ids, key)
			p.descriptors = append(p.descriptors, s)
			p.byID[key] = len(p.descriptors)
			return nil
		},
		OnMetricSamples: func(id signal.MetricSeriesID, ts []int64, values, weights []float64) error {
			key := assignedKey(id)
			descriptor := p.byID[key]
			if descriptor == 0 {
				return errors.Wrap(wal.ErrCorrupt, "assigned replica sample has no registration")
			}
			p.runs = append(p.runs, replicaRun{
				id: key, descriptor: descriptor, ts: ts, values: values, weights: weights,
			})
			return nil
		},
	})
}
