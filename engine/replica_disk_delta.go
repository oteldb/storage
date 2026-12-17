package engine

import (
	"context"

	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/signal"
)

// replicaDiskDelta describes a clean transition between immutable part sets.
type replicaDiskDelta struct {
	added      []*part
	newIDs     []signal.SeriesID
	count      int64
	removedIDs int64
	reuseCache bool
}

// prepareReplicaDiskDelta must run before adoption releases the dropped readers.
// A mirror can have pruned the old files already, in which case recount the new catalog.
func (e *Engine) prepareReplicaDiskDelta(ctx context.Context, l *indexLoad) *replicaDiskDelta {
	if !e.cfg.DiskSeries || !e.cfg.SeparateSeries || e.term() != 0 || !e.diskSeriesCompleteLocked() ||
		e.hasDetachedSamples() || e.head.retiring.Load() != nil ||
		l.ix.Generation.Term != e.generation.Term || l.carried || l.replaced ||
		len(l.lost) != 0 || len(l.holes) != 0 || len(l.ix.Wanted) != 0 ||
		len(e.foreign) != 0 || len(e.foreignParts) != 0 {
		return nil
	}
	added, dropped, common := replicaPartDifference(e.parts, l.parts)
	state := e.head.disk
	delta := replicaDiskDelta{added: added, count: state.count, removedIDs: state.removedIDs}
	if len(added) == 0 && len(dropped) == 0 {
		delta.reuseCache = l.version == e.indexVersion
		return &delta
	}

	var ok bool
	_ = e.mu.WithReaders(func() error {
		ok = countReplicaPartDelta(ctx, e.head, &delta, dropped, common)
		return nil
	})
	// Bound stale entries in the append-only membership Bloom.
	if !ok || delta.count < 0 || delta.removedIDs > delta.count/pruneDeadDen {
		return nil
	}
	return &delta
}

func replicaPartDifference(before, after []*part) (added, dropped, common []*part) {
	remaining := make(map[*part]struct{}, len(before))
	for _, p := range before {
		remaining[p] = struct{}{}
	}
	for _, p := range after {
		if _, ok := remaining[p]; ok {
			common = append(common, p)
			delete(remaining, p)
		} else {
			added = append(added, p)
		}
	}
	for _, p := range before {
		if _, ok := remaining[p]; ok {
			dropped = append(dropped, p)
		}
	}
	return added, dropped, common
}

func replicaPartIDs(ctx context.Context, parts []*part) (postings.Postings, error) {
	inputs := make([]postings.Postings, 0, len(parts))
	for _, p := range parts {
		ids, err := p.diskSeriesIDs(ctx)
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, ids)
	}
	return postings.Merge(inputs...), nil
}

func countReplicaPartDelta(ctx context.Context, h *head, delta *replicaDiskDelta, dropped, common []*part) bool {
	addedIDs, err := replicaPartIDs(ctx, delta.added)
	if err != nil {
		return false
	}
	droppedIDs, err := replicaPartIDs(ctx, dropped)
	if err != nil {
		return false
	}
	cursors := make([]sidxPositionCursor, len(common))
	add, drop := addedIDs.Next(), droppedIDs.Next()
	for n := 0; add || drop; n++ {
		if n%4096 == 0 && ctx.Err() != nil {
			return false
		}
		var id signal.SeriesID
		isAdd := add && (!drop || addedIDs.At().Less(droppedIDs.At()))
		switch {
		case add && drop && addedIDs.At() == droppedIDs.At():
			add, drop = addedIDs.Next(), droppedIDs.Next()
			continue
		case isAdd:
			id = addedIDs.At()
			add = addedIDs.Next()
		default:
			id = droppedIDs.At()
			drop = droppedIDs.Next()
		}
		if ref, ok := h.series.Ref(id); ok && !h.replicaRetired.has(ref) {
			continue
		}
		if !isAdd || h.disk.mayContain(id) {
			found, err := replicaPartsContain(ctx, common, cursors, id)
			if err != nil {
				return false
			}
			if found {
				continue
			}
		}
		if !isAdd {
			delta.count--
			delta.removedIDs++
			continue
		}
		// Limit scratch when a refresh introduces a large new population.
		if len(delta.newIDs) == 1<<18 {
			return false
		}
		delta.newIDs = append(delta.newIDs, id)
		delta.count++
	}
	return addedIDs.Err() == nil && droppedIDs.Err() == nil
}

func replicaPartsContain(ctx context.Context, parts []*part, cursors []sidxPositionCursor, id signal.SeriesID) (bool, error) {
	for i, p := range parts {
		if !p.index.mayContainID(id) || !p.idBloom.Load().mayContain(id) {
			continue
		}
		_, found, err := cursors[i].position(ctx, p.index, id)
		if found || err != nil {
			return found, err
		}
	}
	return false, nil
}

func (e *Engine) applyReplicaDiskDelta(ctx context.Context, delta *replicaDiskDelta) error {
	if delta.reuseCache {
		return nil
	}
	h := e.head
	next := e.newObservedDiskHeadState(h.disk)
	next.count, next.removedIDs = delta.count, delta.removedIDs
	if h.series.Len() != 0 {
		for _, p := range delta.added {
			if err := e.refreshAddedPartWatermarks(ctx, next, p); err != nil {
				h.disk.complete = false
				return err
			}
		}
	}
	next.bloom = h.disk.bloom
	for _, id := range delta.newIDs {
		next.note(id)
	}
	h.disk = next
	return nil
}

// refreshAddedPartWatermarks only visits newly covered resident IDs. Publishing
// their maxima in batches avoids allocating arrays sized to the entire head.
func (e *Engine) refreshAddedPartWatermarks(ctx context.Context, next *diskHeadState, p *part) error {
	ids, err := p.diskSeriesIDs(ctx)
	if err != nil {
		return err
	}
	var chunk []signal.SeriesID
	for done := false; !done; {
		var watermarks []diskHeadEntry
		chunk = chunk[:0]
		err := e.mu.WithReaders(func() error {
			for range 4096 {
				if !ids.Next() {
					done = true
					break
				}
				if id := ids.At(); e.head.series.Has(id) {
					chunk = append(chunk, id)
				}
			}
			if err := ids.Err(); err != nil {
				return err
			}
			if len(chunk) == 0 {
				return ctx.Err()
			}
			var err error
			watermarks, err = e.diskWatermarksForHead(ctx, []*part{p}, chunk)
			return err
		})
		if err != nil {
			return err
		}
		e.installHeadWatermarks(next, chunk, watermarks)
	}
	return nil
}
