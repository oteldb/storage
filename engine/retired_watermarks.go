package engine

import (
	"context"
	"time"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

// retiredWatermarks retains only the identity state needed by admission after a catalog commit.
// It owns no sample arena and the generation coordinator joins the refresh before publishing again.
type retiredWatermarks struct {
	index      *series.Index
	refs       []uint32
	slots      headSlots
	cache      *diskSeriesCache
	lineage    uint64
	bytes      int64
	done       chan struct{}
	finishedAt time.Time
}

func (r *retiredWatermarks) completionSignal() <-chan struct{} {
	if r == nil {
		return nil
	}
	return r.done
}

func newRetiredWatermarks(cache *diskSeriesCache, frozen *head, lineage uint64) *retiredWatermarks {
	if cache == nil {
		return nil
	}
	return &retiredWatermarks{
		index: frozen.series, refs: frozen.stateRefs, slots: frozen.slots, cache: cache, lineage: lineage,
		bytes: frozen.series.SizeBytes() + memsize.Slice(frozen.stateRefs) + frozen.slots.sizeBytes(),
		done:  make(chan struct{}),
	}
}

func (h *head) historicalState(id signal.SeriesID) (diskHeadEntry, bool) {
	// Ordered ingest can read the overlay off the state lock while the refresh clears it.
	if r := h.retiring.Load(); r != nil && r.cache == h.disk.cache {
		if ref, ok := r.index.Ref(id); ok {
			if ts, seen := r.slots.get(r.refs[ref]); seen {
				return diskHeadEntry{newest: ts, descriptorLineage: r.lineage, exists: true}, true
			}
		}
	}
	return h.disk.cache.get(id)
}

func (e *Engine) mayDeferWatermarkWarmup(g *pressureGeneration) bool {
	return g.registry == nil && g.paired == nil && e.cfg.SeparateSeries && e.fixedHeadRotation() &&
		(e.commitOwnedRotation() || e.standaloneAssignedHeads())
}

func (e *Engine) finishGenerationWatermarks(ctx context.Context, frozen *head, committed bool) *retiredWatermarks {
	// Assigned standalone catalogs have full-width watermarks without compact metadata.
	if committed && (e.compactMetricMetadata || e.standaloneAssignedHeads()) {
		refresh := newRetiredWatermarks(e.head.disk.cache, frozen, e.seriesTable.membershipLineage())
		e.head.retiring.Store(refresh)
		return refresh
	}

	// Preserve the frozen watermark on an ambiguous catalog commit.
	_ = e.mu.WithWriters(func() error {
		return e.rememberGenerationWatermarks(context.WithoutCancel(ctx), frozen)
	})
	return nil
}

func (e *Engine) refreshRetiredWatermarks(ctx context.Context, r *retiredWatermarks) {
	start := time.Now()
	view := r.index.View()
	for i, ref := range r.refs {
		if ts, seen := r.slots.get(ref); seen {
			r.cache.remember(view.ID(i), ts, r.lineage)
		}
		if i%256 == 255 && e.parallel != nil && e.parallel.hooks != nil && e.parallel.hooks.afterFrozenCacheBatch != nil {
			e.parallel.hooks.afterFrozenCacheBatch()
		}
	}
	e.cfg.Obs.Flush.HeadPhase(ctx, "watermark_refresh", time.Since(start))
	e.mu.LockState()
	e.head.retiring.Store(nil)
	e.notifyPressureProgress()
	r.finishedAt = time.Now()
	close(r.done)
	e.mu.UnlockState()
}
