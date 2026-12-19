package engine

import (
	"context"
	"slices"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
)

func (e *Engine) assignMetricSeriesRangesLocked(ix *bucketindex.Index) error {
	published := e.metricSeriesRanges
	if len(e.pendingMetricRanges) != 0 {
		var err error
		published, err = bucketindex.MergeMetricSeriesRanges(published, e.pendingMetricRanges)
		if err != nil {
			return err
		}
		ix.MetricRefHighWater = max(ix.MetricRefHighWater, e.pendingMetricRefMark)
	}
	ix.MetricSeriesRanges = published
	if !e.cfg.MetricSeriesReferences || e.seriesTable == nil {
		return nil
	}
	var assigned []bucketindex.MetricSeriesRange
	for _, root := range e.seriesTable.roots {
		// A stale private owner can have an unbound copy of a root already assigned elsewhere.
		// Only the first publication of a new private root may assign its coordinates.
		if e.cfg.PrivateSeriesBackend && root.durable {
			continue
		}
		if _, ok := slices.BinarySearchFunc(published, root.binding.Prefix, compareMetricSeriesRange); ok {
			continue
		}
		count := root.run.Count()
		first, err := ix.ReserveMetricSeriesRefs(uint64(count))
		if err != nil {
			return errors.Wrapf(err, "allocate metric series references for %q", root.binding.Prefix)
		}
		rng := bucketindex.MetricSeriesRange{Root: root.binding.Prefix, First: first, Count: count}
		if e.cfg.PrivateSeriesBackend {
			rng.Term = ix.Generation.Term
		}
		assigned = append(assigned, rng)
	}
	if len(assigned) != 0 {
		// The attempted ranges belong to this candidate until its CAS succeeds.
		assigned = append(assigned, published...)
		slices.SortFunc(assigned, func(a, b bucketindex.MetricSeriesRange) int {
			return strings.Compare(a.Root, b.Root)
		})
		ix.MetricSeriesRanges = assigned
	}
	return nil
}

func (e *Engine) prepareCatalogSeriesRoots(ctx context.Context, ix *bucketindex.Index) (*seriesSnapshot, error) {
	roots, err := e.prepareSeriesRoots(ctx, ix.SeriesRoots, ix.RetiredSeriesRoots)
	if err != nil || roots == nil {
		return roots, err
	}
	for _, root := range roots.roots {
		if root.durable && root.run.CollisionHighWater() > ix.MetricCollisionHighWater {
			roots.release()
			return nil, errors.Wrapf(bucketindex.ErrCorrupt, "assigned collision high-water mark for %q", root.binding.Prefix)
		}
		i, ok := slices.BinarySearchFunc(ix.MetricSeriesRanges, root.binding.Prefix, compareMetricSeriesRange)
		if ok && ix.MetricSeriesRanges[i].Count != root.run.Count() {
			roots.release()
			return nil, errors.Wrapf(bucketindex.ErrCorrupt, "metric series range count for %q", root.binding.Prefix)
		}
	}
	for _, root := range roots.roots {
		if slices.Contains(ix.SeriesRoots, root.binding) {
			root.published.Store(true)
		}
	}
	return roots, nil
}

func compareMetricSeriesRange(r bucketindex.MetricSeriesRange, prefix string) int {
	return strings.Compare(r.Root, prefix)
}
