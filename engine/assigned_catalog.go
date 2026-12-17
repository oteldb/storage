package engine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

func (e *Engine) validateMetricIDCatalog(ix *bucketindex.Index, version backend.Version) error {
	assigned := ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs != 0
	if assigned && !e.cfg.AssignedMetricIDs || !assigned && e.cfg.AssignedMetricIDs && version != backend.VersionAbsent {
		return errors.Wrap(bucketindex.ErrCorrupt, "metric catalog and configured ID format disagree")
	}
	return e.validateSeriesCatalog(ix)
}

func (e *Engine) adoptAssignedHighWater(ix *bucketindex.Index) {
	e.assignedHighWater.Store(max(e.assignedHighWater.Load(), uint64(ix.MetricCollisionHighWater)))
}

// initializeAssignedCatalog writes the format capability before any WAL appends.
func (e *Engine) initializeAssignedCatalog(ctx context.Context, mode loadMode) error {
	if !e.cfg.AssignedMetricIDs {
		return nil
	}
	if e.metricFeatures&bucketindex.MetricFeatureAssignedIDs == 0 && mode == loadOwner {
		if err := e.updateIndexLocked(ctx); err != nil {
			return err
		}
	}
	// A fresh replica can receive an assigned head before the owner publishes parts.
	e.assignedReady.Store(e.cfg.Term != nil || e.metricFeatures&bucketindex.MetricFeatureAssignedIDs != 0)
	return nil
}

// prepareAssignedPrimary closes the writer-tenure fence before assigning IDs.
func (e *Engine) prepareAssignedPrimary(ctx context.Context) error {
	if e.cfg.Term == nil {
		return nil
	}
	e.mu.RLock()
	term := e.term()
	established := e.established == term
	e.mu.RUnlock()
	if term == 0 {
		return errors.Wrap(bucketindex.ErrSuperseded, "no assigned metric writer tenure")
	}
	if established {
		return nil
	}
	return e.establishTenure(ctx)
}

func (e *Engine) checkAssignedTenure(term uint64) error {
	if e.cfg.Term == nil {
		return nil
	}
	if term == 0 || term < e.assignedReplicaTerm {
		return errors.Wrap(bucketindex.ErrSuperseded, "assigned metric writer tenure replaced")
	}
	return e.tenureLocked(term)
}
