package engine

import (
	"slices"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/faultbackend"
	"github.com/oteldb/storage/internal/seriestable"
)

func TestMetricSeriesReferencesRebaseAndReopen(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be := backend.Memory()
	e := separateCatalogEngine(be)
	e.cfg.MetricSeriesReferences = true
	root := catalogRoot(t, be, "series-catalog/s-existing", 1)
	ix := bucketindex.Index{SeriesRoots: []bucketindex.SeriesRoot{root}}
	_, err := ix.ReserveMetricSeriesRefs(1)
	require.NoError(t, err)
	ix.MetricSeriesRanges = []bucketindex.MetricSeriesRange{{Root: root.Prefix, First: 1, Count: 1}}
	version, err := ix.Save(ctx, be, e.indexKey(), backend.VersionAbsent)
	require.NoError(t, err)
	require.NoError(t, e.LoadParts(ctx))

	// Force the first flush CAS to lose to a higher allocation mark.
	_, err = ix.ReserveMetricSeriesRefs(1 << 40)
	require.NoError(t, err)
	ix.Generation = ix.Generation.Next(0)
	_, err = ix.Save(ctx, be, e.indexKey(), version)
	require.NoError(t, err)

	s := benchSeries(2)
	ok, err := e.Append(s, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(ctx))
	stored, err := bucketindex.Load(ctx, be, e.indexKey())
	require.NoError(t, err)
	require.Len(t, stored.MetricSeriesRanges, 2)
	require.Contains(t, stored.MetricSeriesRanges, ix.MetricSeriesRanges[0])
	require.Equal(t, ix.MetricRefHighWater+1, stored.MetricRefHighWater)
	require.NoError(t, e.Close(ctx))

	// A reader with assignments disabled can still use the committed bindings.
	reopened := separateCatalogEngine(be)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	require.NoError(t, reopened.LoadParts(ctx))
	require.Equal(t, stored.MetricSeriesRanges, reopened.metricSeriesRanges)
	i := slices.IndexFunc(reopened.metricSeriesRanges, func(r bucketindex.MetricSeriesRange) bool {
		return r.First == stored.MetricRefHighWater
	})
	require.NotEqual(t, -1, i)
	rng := reopened.metricSeriesRanges[i]
	i = slices.IndexFunc(reopened.seriesTable.roots, func(root *seriesRootHandle) bool {
		return root.binding.Prefix == rng.Root
	})
	require.NotEqual(t, -1, i)
	handle := reopened.seriesTable.roots[i]
	reader, err := handle.run.OpenReferences(ctx, seriestable.ReferenceRange{
		Digest: handle.binding.ManifestDigest, First: rng.First, Count: rng.Count,
	})
	require.NoError(t, err)
	id, err := reader.ID(rng.First)
	require.NoError(t, err)
	require.Equal(t, s.Hash(), id)
	require.NoError(t, reader.Close())
}

func TestMetricSeriesReferencesCommitFailureAndRetirement(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be := newCleanupFaultBackend()
	e := separateCatalogEngine(be)
	e.cfg.MetricSeriesReferences = true
	for seed := range 2 {
		ok, err := e.Append(benchSeries(seed), int64(seed+1), 1)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
	}
	require.EqualValues(t, 2, e.metricRefHighWater)
	previous := slices.Clone(e.metricSeriesRanges)
	require.Len(t, previous, 2)
	failure := errors.New("injected catalog failure")
	be.Add(faultbackend.Rule{Kind: faultbackend.CompareAndSwap, Err: failure})
	_, err := e.MergeSeriesStep(ctx, false)
	require.ErrorIs(t, err, failure)
	require.Equal(t, previous, e.metricSeriesRanges)
	require.EqualValues(t, 2, e.metricRefHighWater)
	be.Reset()

	e.mu.Lock()
	err = e.updateIndexLocked(ctx)
	e.mu.Unlock()
	require.NoError(t, err)

	stored, err := bucketindex.Load(ctx, be, e.indexKey())
	require.NoError(t, err)
	require.Len(t, stored.RetiredSeriesRoots, 2)
	require.Len(t, stored.SeriesRoots, 1)
	require.Len(t, stored.MetricSeriesRanges, 3)
	require.EqualValues(t, 4, stored.MetricRefHighWater)
	for _, old := range previous {
		require.Contains(t, stored.MetricSeriesRanges, old)
	}
	require.Contains(t, stored.MetricSeriesRanges, bucketindex.MetricSeriesRange{
		Root: stored.SeriesRoots[0].Prefix, First: 3, Count: 2,
	})
	require.NoError(t, e.Close(ctx))
}

func TestMetricSeriesReferencesRejectWrongDictionaryCount(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be := backend.Memory()
	e := separateCatalogEngine(be)
	root := catalogRoot(t, be, "series-catalog/s-existing", 1)
	ix := bucketindex.Index{
		SeriesRoots:        []bucketindex.SeriesRoot{root},
		MetricRefHighWater: 2,
		MetricSeriesRanges: []bucketindex.MetricSeriesRange{{Root: root.Prefix, First: 1, Count: 2}},
	}
	_, err := ix.Save(ctx, be, e.indexKey(), backend.VersionAbsent)
	require.NoError(t, err)
	require.ErrorIs(t, e.LoadParts(ctx), bucketindex.ErrCorrupt)
	require.Nil(t, e.seriesTable)
	require.Empty(t, e.metricSeriesRanges)
}
