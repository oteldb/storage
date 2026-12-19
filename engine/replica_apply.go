package engine

import (
	"crypto/sha256"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type replicaRun struct {
	id              signal.SeriesID
	descriptor      int
	ts              []int64
	values, weights []float64
}

type replicaPreparation struct {
	byID            map[signal.SeriesID]int
	ids             []signal.SeriesID
	descriptors     []signal.Series
	runs            []replicaRun
	bindings        []preparedReplicaBinding
	canonical       []byte
	missingBindings []int
	batchDigest     [sha256.Size]byte
}

var (
	replicaPreparations = make(chan struct{}, maxPreparedBatches)
	freeReplica         = make(chan *replicaPreparation, maxPreparedBatches)
)

func takeReplicaPreparation() *replicaPreparation {
	select {
	case replicaPreparations <- struct{}{}:
	default:
		return nil
	}
	select {
	case p := <-freeReplica:
		return p
	default:
		return &replicaPreparation{byID: make(map[signal.SeriesID]int)}
	}
}

func releaseReplicaPreparation(p *replicaPreparation) {
	if len(p.descriptors) <= maxPreparedBatchSamples && len(p.runs) <= maxPreparedBatchSamples {
		clear(p.byID)
		clear(p.descriptors)
		clear(p.runs)
		p.ids, p.descriptors, p.runs = p.ids[:0], p.descriptors[:0], p.runs[:0]
		p.bindings = p.bindings[:0]
		p.missingBindings = p.missingBindings[:0]
		if cap(p.canonical) > maxPreparedFrameBytes {
			p.canonical = nil
		}
		p.canonical = p.canonical[:0]
		freeReplica <- p
	}
	<-replicaPreparations
}

func (p *replicaPreparation) prepare(data []byte) error {
	add := func(id signal.SeriesID, ts []int64, values, weights []float64) {
		if len(ts) != 0 {
			p.runs = append(p.runs, replicaRun{
				id: id, descriptor: p.byID[id], ts: ts, values: values, weights: weights,
			})
		}
	}
	return wal.Replay(data, wal.Handlers{
		OnSeries: func(id signal.SeriesID, s signal.Series) error {
			if p.byID[id] == 0 {
				p.ids = append(p.ids, id)
			}
			p.descriptors = append(p.descriptors, s)
			p.byID[id] = len(p.descriptors)
			return nil
		},
		OnSamples: func(id signal.SeriesID, ts []int64, values []float64) error {
			add(id, ts, values, nil)
			return nil
		},
		OnSamplesSF: func(id signal.SeriesID, ts []int64, values, weights []float64) error {
			add(id, ts, values, weights)
			return nil
		},
	})
}

func (e *Engine) applyDiskReplicated(data []byte) error {
	var p *replicaPreparation
	if len(data) <= maxPreparedFrameBytes {
		p = takeReplicaPreparation()
		if p != nil {
			defer releaseReplicaPreparation(p)
			if err := p.prepare(data); err != nil {
				return err
			}
		}
	}

	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return err
	}
	defer e.clearDiskPendingLocked()

	if p == nil {
		return e.applyDiskReplicatedLocked(data)
	}
	return e.applyPreparedReplicaLocked(p)
}

func (e *Engine) applyPreparedReplicaLocked(p *replicaPreparation) error {
	defer e.walB.reset()
	e.preloadAuthoritativeSeriesBatchLocked(p.ids)
	for _, run := range p.runs {
		var s signal.Series
		if run.descriptor != 0 {
			s = p.descriptors[run.descriptor-1]
		}
		if err := e.stageReplicaRun(run.id, s, run.descriptor != 0, run.ts, run.values, run.weights); err != nil {
			return err
		}
	}
	e.walB.apply(e.head)
	return nil
}

func (e *Engine) stageReplicaRun(id signal.SeriesID, s signal.Series, described bool, ts []int64, values, weights []float64) error {
	if len(ts) != 0 && !described && !e.head.series.Has(id) {
		return errors.Wrap(wal.ErrCorrupt, "replica samples have no series descriptor")
	}
	materialize := func() signal.Series { return s }
	batch := e.walB
	for i, t := range ts {
		weight := 1.0
		if weights != nil {
			weight = weights[i]
		}
		batch.admit(e.head, id, t, values[i], weight, 0, AppendLimits{}, materialize)
	}
	return nil
}
