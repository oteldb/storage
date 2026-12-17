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
	ix.MetricSeriesRanges = published
	if !e.cfg.MetricSeriesReferences || e.seriesTable == nil {
		return nil
	}
	var assigned []bucketindex.MetricSeriesRange
	for _, root := range e.seriesTable.roots {
		if _, ok := slices.BinarySearchFunc(published, root.binding.Prefix, compareMetricSeriesRange); ok {
			continue
		}
		count := root.run.Count()
		first, err := ix.ReserveMetricSeriesRefs(uint64(count))
		if err != nil {
			return errors.Wrapf(err, "allocate metric series references for %q", root.binding.Prefix)
		}
		assigned = append(assigned, bucketindex.MetricSeriesRange{Root: root.binding.Prefix, First: first, Count: count})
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
	if err != nil || roots == nil || len(ix.MetricSeriesRanges) == 0 {
		return roots, err
	}
	for _, root := range roots.roots {
		i, ok := slices.BinarySearchFunc(ix.MetricSeriesRanges, root.binding.Prefix, compareMetricSeriesRange)
		if ok && ix.MetricSeriesRanges[i].Count != root.run.Count() {
			roots.release()
			return nil, errors.Wrapf(bucketindex.ErrCorrupt, "metric series range count for %q", root.binding.Prefix)
		}
	}
	return roots, nil
}

func compareMetricSeriesRange(r bucketindex.MetricSeriesRange, prefix string) int {
	return strings.Compare(r.Root, prefix)
}
