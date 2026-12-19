package engine

import (
	"bytes"
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func (e *Engine) assignedWALReuse() bool {
	return e.metricFeatures&bucketindex.MetricFeatureAssignedWALReuse != 0
}

func (e *Engine) assignedRegistrationRecoverable(a *walSeriesAcc, scope uint64) bool {
	return e.assignedCatalogCanRecover(a) ||
		scope != 0 && a.knownRef && e.head.slots.hasWALDescriptor(e.head.stateRefs[a.identityRef], scope)
}

func (e *Engine) assignedCatalogCanRecover(a *walSeriesAcc) bool {
	// Private startup must replay the local suffix while descriptor repair is
	// still deferred. Keep an independent registration in that WAL epoch.
	if e.cfg.PrivateSeriesBackend {
		return false
	}
	lineage := e.seriesTable.membershipLineage()
	if lineage == 0 {
		return false
	}
	if a.descriptorLineage == lineage {
		return true
	}
	proofs := &e.head.descriptorProofs
	return a.knownRef && proofs.lineage == lineage && proofs.has(a.identityRef)
}

func (e *Engine) replayAssignedCatalogBinding(ctx context.Context, id signal.MetricSeriesID) error {
	if err := e.replayResidentGuard(0); err != nil {
		return err
	}
	key := assignedKey(id)
	raw, err := e.publishedAssignedDescriptor(ctx, key)
	if err != nil {
		return err
	}
	identity, consumed, err := signal.DecodeSeries(raw)
	fingerprint := signal.MetricFingerprint(raw)
	if err != nil || consumed != len(raw) || id < signal.MetricCollisionBit && id != fingerprint {
		return errors.Wrapf(wal.ErrCorrupt, "invalid catalog binding for assigned WAL ID %d", id)
	}
	if err := e.checkAssignedBinding(ctx, id, raw); err != nil {
		return err
	}
	e.noteAssignedAlias(fingerprint, id)
	e.preloadAuthoritativeSeriesLocked(key)
	e.head.register(series.Entry{ID: key, Series: identity})
	if ref, ok := e.head.series.Ref(key); ok {
		e.head.descriptorProofs.add(ref, e.seriesTable.membershipLineage())
	}
	e.clearDiskPendingLocked()
	return nil
}

func (e *Engine) publishedAssignedDescriptor(ctx context.Context, key signal.SeriesID) ([]byte, error) {
	var raw []byte
	if e.seriesTable != nil {
		for _, root := range e.seriesTable.roots {
			if !root.published.Load() || !root.run.MayContainID(key) {
				continue
			}
			var err error
			raw, err = readAssignedWALDescriptor(ctx, root, key, raw)
			if err != nil {
				return nil, err
			}
		}
	}
	if raw == nil {
		return nil, errors.Wrapf(wal.ErrCorrupt, "missing catalog binding for assigned WAL ID %d", key.Lo)
	}
	return raw, nil
}

func readAssignedWALDescriptor(ctx context.Context, root *seriesRootHandle, key signal.SeriesID, raw []byte) ([]byte, error) {
	r, err := root.run.NewReader(ctx)
	if err != nil {
		return nil, err
	}
	found, ok, err := r.LookupRaw(key)
	if err == nil && ok {
		switch {
		case raw == nil:
			raw = bytes.Clone(found)
		case !bytes.Equal(raw, found):
			err = errors.Wrapf(wal.ErrCorrupt, "conflicting catalog bindings for assigned WAL ID %d", key.Lo)
		}
	}
	closeErr := r.Close()
	if err != nil {
		return nil, err
	}
	return raw, closeErr
}
