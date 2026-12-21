package engine

import (
	"context"
	"slices"

	"github.com/oteldb/storage/signal"
)

type preparedReplicaBinding struct {
	start, end  int
	fingerprint signal.MetricSeriesID
	published   bool
	headProof   bool
}

var replicaBindingProbes = make(chan struct{}, maxPreparedBatches)

func (p *replicaPreparation) prepareReplicaBindings() {
	p.bindings = slices.Grow(p.bindings[:0], len(p.descriptors))[:len(p.descriptors)]
	clear(p.bindings)
	for _, run := range p.runs {
		i := run.descriptor - 1
		binding := &p.bindings[i]
		if binding.end != 0 {
			continue
		}
		binding.start = len(p.canonical)
		p.canonical = p.descriptors[i].AppendHashInput(p.canonical)
		binding.end = len(p.canonical)
	}
}

func (b *preparedReplicaBinding) hash(raw []byte) signal.MetricSeriesID {
	if b.fingerprint == 0 {
		b.fingerprint = signal.MetricFingerprint(raw)
	}
	return b.fingerprint
}

func (e *Engine) collectUnverifiedReplicaBindings(p *replicaPreparation, snapshot *seriesSnapshot, term uint64) bool {
	e.head.replicaBindings.begin(snapshot, term)
	p.missingBindings = p.missingBindings[:0]
	for i := range p.bindings {
		b := &p.bindings[i]
		b.published = false
		b.headProof = false
		if b.end == 0 {
			continue
		}
		id := p.ids[i]
		raw := p.canonical[b.start:b.end]
		if e.head.hasVerifiedReplicaBinding(id, raw) {
			b.headProof = true
			continue
		}
		if snapshot == nil {
			continue
		}
		if directory := e.replicaBindings; directory != nil {
			key := signal.SeriesID{Hi: snapshot.version, Lo: id.Lo}
			if seen, ok := directory.Get(key, raw); ok && seen == term {
				continue
			}
		}
		p.missingBindings = append(p.missingBindings, i)
	}
	return len(p.missingBindings) != 0
}

// probeReplicaBindings retains the exact catalog while admitting writers. It returns with the gate held.
func (e *Engine) probeReplicaBindings(ctx context.Context, p *replicaPreparation, snapshot *seriesSnapshot, term uint64) (bool, error) {
	snapshot.acquire()
	e.mu.UnlockWriter()
	for i := range p.bindings {
		p.bindings[i].headProof = false
	}
	err := p.readReplicaBindings(ctx, snapshot)
	snapshot.release()
	e.mu.LockWriter()
	return e.seriesTable == snapshot && e.term() == term, err
}

func (p *replicaPreparation) readReplicaBindings(ctx context.Context, snapshot *seriesSnapshot) error {
	select {
	case replicaBindingProbes <- struct{}{}:
		defer func() { <-replicaBindingProbes }()
	case <-ctx.Done():
		return ctx.Err()
	}
	for _, i := range p.missingBindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := &p.bindings[i]
		raw := p.canonical[b.start:b.end]
		published, err := snapshot.checkAssignedBinding(ctx, nil, signal.MetricSeriesID(p.ids[i].Lo), b.hash(raw), raw)
		if err != nil {
			return err
		}
		b.published = published
	}
	return nil
}

func (e *Engine) rememberReplicaBindings(p *replicaPreparation, version, term uint64) {
	if directory := e.replicaBindings; directory != nil && version != 0 {
		for _, i := range p.missingBindings {
			if b := p.bindings[i]; b.published {
				key := signal.SeriesID{Hi: version, Lo: p.ids[i].Lo}
				directory.Put(key, p.canonical[b.start:b.end], term)
			}
		}
	}
}
