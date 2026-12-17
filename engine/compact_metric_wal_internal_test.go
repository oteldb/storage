package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestCompactMetricWALReplaysRetiredReferences(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e, fs := newReturningIDEngine(t, files)
	e.cfg.PackedWAL = true
	e.cfg.MetricSeriesReferences = true
	e.seriesIDs = seriestable.NewIDCache(1 << 20)
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	batches := [][]signal.Series{
		{stagedTestSeries("a"), stagedTestSeries("b")},
		{stagedTestSeries("c"), stagedTestSeries("d")},
	}
	for i, batch := range batches {
		result, err := appendPackedWALFixture(t, e, batch, packedWALTime+int64(i)*100)
		require.NoError(t, err)
		require.Equal(t, len(batch), result.Accepted)
		require.NoError(t, e.Flush(ctx))
	}
	require.NotZero(t, e.metricFeatures&bucketindex.MetricFeatureCompactReferenceWAL)
	require.Len(t, e.metricSeriesRanges, 2)
	batch := batches[0]
	idx, err := e.seriesTable.roots[1].run.NewReader(ctx)
	require.NoError(t, err)
	_, found, err := idx.LookupRaw(batch[0].Hash())
	require.NoError(t, err)
	require.NoError(t, idx.Close())
	if !found {
		batch = batches[1]
	}
	result, err := appendPackedWALFixture(t, e, batch, packedWALTime+200)
	require.NoError(t, err)
	require.Equal(t, len(batch), result.Accepted)
	entries, err := fs.ReadDir(".")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	payload, err := fs.ReadFile(entries[0].Name())
	require.NoError(t, err)
	var refs []uint64
	require.NoError(t, wal.Replay(payload, wal.Handlers{OnCompactReferences: func(got []uint64, _ []int64, _ []float64) error {
		refs = append(refs, got...)
		return nil
	}}))
	require.Len(t, refs, 2)
	require.ErrorIs(t, wal.Replay(payload, wal.Handlers{}), wal.ErrCorrupt)

	changed, err := e.MergeSeriesStep(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.seriesRetired, 2)
	cfg := e.cfg
	cfg.WAL, cfg.PackedWAL, cfg.MetricSeriesReferences = nil, false, false
	reopened := newCanonicalTestEngine(cfg)
	t.Cleanup(func() { require.NoError(t, reopened.CloseWAL()) })
	require.NoError(t, reopened.LoadPartsReadOnly(ctx))
	require.NoError(t, reopened.replayMetricWAL(ctx, "", func(h wal.Handlers) error { return wal.Replay(payload, h) }))
	for _, s := range batch {
		require.Equal(t, []int64{packedWALTime + 200}, headTS(reopened.head, s))
	}
}
