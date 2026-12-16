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
	e.assignedReady.Store(e.metricFeatures&bucketindex.MetricFeatureAssignedIDs != 0)
	return nil
}
