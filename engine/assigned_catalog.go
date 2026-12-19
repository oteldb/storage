package engine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/signal"
)

func uses64BitMetricIDs(cfg Config) bool {
	return signal.MetricSeriesIDBits == 64 && cfg.SeparateSeries &&
		cfg.Backend != nil && !cfg.Backend.IsEphemeral()
}

func (e *Engine) uses64BitMetricIDs() bool { return signal.MetricSeriesIDBits == 64 && e.metricIDs64 }

func (e *Engine) standaloneAssignedHeads() bool {
	return e.uses64BitMetricIDs() && e.cfg.Term == nil && e.cfg.WriterID == ""
}

func (e *Engine) validateMetricIDCatalog(ix *bucketindex.Index, version backend.Version) error {
	assigned := ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs != 0
	if assigned && !e.uses64BitMetricIDs() || !assigned && e.uses64BitMetricIDs() && version != backend.VersionAbsent {
		return errors.Wrap(bucketindex.ErrCorrupt, "metric catalog and build-selected ID format disagree")
	}
	return e.validateSeriesCatalog(ix)
}

func (e *Engine) adoptAssignedHighWater(ix *bucketindex.Index) {
	e.assignedHighWater.Store(max(e.assignedHighWater.Load(), uint64(ix.MetricCollisionHighWater)))
}

// initializeAssignedCatalog writes the format capability before any WAL appends.
func (e *Engine) initializeAssignedCatalog(ctx context.Context, mode loadMode) error {
	if !e.uses64BitMetricIDs() {
		return nil
	}
	required := bucketindex.MetricFeatureAssignedIDs
	if e.cfg.WAL != nil {
		required |= bucketindex.MetricFeatureAssignedWALReuse
	}
	// A local owner can observe a visible catalog rename after a predecessor's
	// unconfirmed commit. Confirm the capability and this catalog before reuse.
	if mode == loadOwner && (e.metricFeatures&required != required || e.cfg.WAL != nil) {
		if err := e.updateIndexLocked(ctx); err != nil {
			return err
		}
	}
	// A fresh replica can receive an assigned head before the owner publishes parts.
	e.assignedReady.Store(e.cfg.Term != nil || e.metricFeatures&bucketindex.MetricFeatureAssignedIDs != 0)
	return nil
}

// preparePrivateWALRecovery retains the checkpoint and verified layout while reads are fenced.
func (e *Engine) preparePrivateWALRecovery(ix *bucketindex.Index) {
	if e.uses64BitMetricIDs() {
		e.adoptAssignedHighWater(ix)
		e.assignedReady.Store(true)
	}
	e.flushedEpoch = ix.WriterEpoch(e.cfg.WriterID)
	e.setRecoveryWALEpoch()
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
