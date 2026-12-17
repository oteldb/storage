//go:build oteldb_metric_series_ids_64

package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedRuntimeFlushReplayAndMerge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	dir := t.TempDir()
	log, err := wal.Create(dir, 0)
	require.NoError(t, err)
	cfg := Config{Backend: be, Prefix: "assigned", WAL: log, DiskSeries: true,
		MetricSeriesChunks: true, SeparateSeries: true}
	e := New(cfg)
	require.NoError(t, e.LoadParts(ctx))

	first := stagedTestSeries("first")
	second := stagedTestSeries("second")
	for i, s := range []signal.Series{first, second} {
		ok, err := e.Append(s, int64(100+i*100), float64(i+1))
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
	}
	ok, err := e.Append(first, 300, 3)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, e.CloseWAL())
	cfg.WAL = nil
	readonly := cfg
	readonly.SeparateSeries = false
	require.ErrorContains(t, New(readonly).LoadPartsReadOnly(ctx), "build-selected ID format")

	recovered := New(cfg)
	require.NoError(t, recovered.LoadParts(ctx))
	require.NoError(t, recovered.Replay(ctx, dir))
	require.Equal(t, 1, recovered.HeadSampleCount())
	changed, err := recovered.MergeSeriesStep(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, recovered.Flush(ctx))
	require.NoError(t, recovered.Merge(ctx, 0))

	ix, err := bucketindex.Load(ctx, be, recovered.indexKey())
	require.NoError(t, err)
	require.NotZero(t, ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs)
	require.Len(t, ix.SeriesRoots, 1)
	for _, p := range recovered.parts {
		require.True(t, p.index.paged.assigned)
	}
	it, err := recovered.Fetch(ctx, fetch.Request{Start: 0, End: 400})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 2)
	for _, b := range batches {
		switch {
		case b.Series.Equal(first):
			require.Equal(t, []int64{100, 300}, b.Timestamps)
		case b.Series.Equal(second):
			require.Equal(t, []int64{200}, b.Timestamps)
		default:
			t.Fatal("unexpected series", b.Series)
		}
	}
	require.NoError(t, recovered.Close(ctx))
}
