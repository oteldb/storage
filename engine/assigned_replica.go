package engine

import (
	"context"
	"crypto/sha256"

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
	p.prepareReplicaBindings()
	tag, tagged := replbatch.FromContext(ctx)
	if tagged && e.cfg.ReplicaBatchCoverage {
		p.batchDigest = sha256.Sum256(data)
	}
	return e.applyCheckedAssignedReplica(ctx, p, tag, tagged)
}

func (e *Engine) applyCheckedAssignedReplica(ctx context.Context, p *replicaPreparation, tag replbatch.Tag, tagged bool) error {
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	for {
		if err := e.checkReplicaAuthority(ctx, tag, tagged); err != nil {
			return err
		}
		if err := e.flushResidentHeadLocked(); err != nil {
			return err
		}
		if err := e.checkReplicaAuthority(ctx, tag, tagged); err != nil {
			return err
		}
		snapshot, term := e.seriesTable, e.term()
		if !e.collectUnverifiedReplicaBindings(p, snapshot, tag.Term) {
			break
		}
		if current, err := e.probeReplicaBindings(ctx, p, snapshot, term); current {
			if err != nil {
				return err
			}
			// A pressure wait before apply can replace the catalog or writer again.
			if !e.residentHeadOverBudgetLocked() {
				if err := e.checkReplicaAuthority(ctx, tag, tagged); err != nil {
					return err
				}
				break
			}
		}
	}
	defer e.clearDiskPendingLocked()
	if slab := e.head.replicaSlabs.batches[tag]; slab != nil {
		if slab.digest != p.batchDigest {
			return errors.Wrap(wal.ErrCorrupt, "replica batch tag has a different payload")
		}
		return nil
	}
	return e.applyPreparedAssignedReplica(p, tag)
}

func (e *Engine) checkReplicaAuthority(ctx context.Context, tag replbatch.Tag, tagged bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.fenceLocked(); err != nil {
		return err
	}
	if e.cfg.Term != nil && (!tagged || tag.Term < max(e.generation.Term, e.term(), e.assignedReplicaTerm)) {
		return errors.Wrap(bucketindex.ErrSuperseded, "stale assigned metric replica write")
	}
	return nil
}

func (e *Engine) applyPreparedAssignedReplica(p *replicaPreparation, tag replbatch.Tag) error {
	defer e.walB.reset()
	e.preloadAuthoritativeSeriesBatchLocked(p.ids)
	proofs := &e.head.replicaBindings
	proofs.begin(e.seriesTable, tag.Term)
	needsProofs := false
	for _, run := range p.runs {
		binding := &p.bindings[run.descriptor-1]
		s := p.descriptors[run.descriptor-1]
		raw := p.canonical[binding.start:binding.end]
		id := signal.MetricSeriesID(run.id.Lo)
		if !binding.headProof {
			fingerprint := binding.hash(raw)
			if err := e.checkAssignedHeadBinding(run.id, fingerprint, raw); err != nil {
				return err
			}
			e.noteAssignedAlias(fingerprint, id)
			needsProofs = true
		}
		if err := e.stageReplicaRun(run.id, s, true, run.ts, run.values, run.weights); err != nil {
			return err
		}
	}
	e.installReplicaBatchSlab(tag, p.batchDigest)
	e.walB.apply(e.head)
	e.rememberReplicaBindings(p, proofs.lineage, tag.Term)
	if needsProofs {
		for i, id := range e.walB.order {
			acc := &e.walB.accs[i]
			ref := acc.identityRef
			if !acc.knownRef {
				ref, _ = e.head.series.Ref(id)
			}
			proofs.add(ref, proofs.lineage)
		}
	}
	e.assignedReplicaTerm = max(e.assignedReplicaTerm, tag.Term)
	return nil
}

// replicaBindingProofs records two-way binding checks for active head ordinals.
type replicaBindingProofs struct {
	descriptorProofs

	term uint64
}

func (p *replicaBindingProofs) begin(snapshot *seriesSnapshot, term uint64) {
	var version uint64
	if snapshot != nil {
		version = snapshot.version
	}
	// A new root can publish a previously absent binding even if membership lineage is unchanged.
	if p.lineage != version || p.term != term {
		clear(p.bits)
		p.lineage, p.term = version, term
	}
}

func (h *head) hasVerifiedReplicaBinding(id signal.SeriesID, raw []byte) bool {
	ref, found := h.series.Ref(id)
	return found && h.replicaBindings.has(ref) && h.series.View().EqualCanonical(int(ref), raw)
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
