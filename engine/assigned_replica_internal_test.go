//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedReplicaRejectsStaleAndConflictingID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	var term uint64
	cfg := Config{Backend: files, Prefix: "assigned", WriterID: "replica", Term: func() uint64 { return term },
		DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true, PrivateSeriesBackend: true}
	e := New(cfg)
	require.NoError(t, e.LoadPartsUnclaimed(ctx))

	const alias = signal.MetricCollisionBit + 32
	first := stagedTestSeries("first")
	second := stagedTestSeries("second")
	var sequence replbatch.Sequencer
	stale := replbatch.WithTag(ctx, sequence.Next(1))
	current := replbatch.WithTag(ctx, sequence.Next(2))
	frame := func(id signal.MetricSeriesID, s signal.Series, ts int64) []byte {
		t.Helper()
		var data bytes.Buffer
		w := wal.NewWriter(&data)
		require.NoError(t, w.WriteMetricRegistration(id, s))
		require.NoError(t, w.WriteMetricSamples(id, []int64{ts}, []float64{float64(ts)}, nil))
		return data.Bytes()
	}
	require.NoError(t, e.ApplyReplicatedContext(current, frame(alias, first, 100)))
	require.ErrorIs(t, e.ApplyReplicatedContext(stale, frame(alias, first, 200)), bucketindex.ErrSuperseded)

	mixed := frame(signal.MetricFingerprint(second.AppendHashInput(nil)), second, 200)
	mixed = append(mixed, frame(alias, second, 200)...)
	require.ErrorIs(t, e.ApplyReplicatedContext(current, mixed), wal.ErrCorrupt)
	require.Equal(t, 1, e.HeadSampleCount(), "an invalid replica batch publishes no samples")

	term = 3
	ok, err := e.Append(first, 300, 300)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(ctx))
	ix, err := bucketindex.Load(ctx, files, e.indexKey())
	require.NoError(t, err)
	require.Equal(t, alias, ix.MetricCollisionHighWater)
	require.NoError(t, e.Close(ctx))

	recovered := New(cfg)
	require.NoError(t, recovered.LoadPartsUnclaimed(ctx))
	require.EqualValues(t, alias, recovered.assignedHighWater.Load())
	it, err := recovered.Fetch(ctx, fetch.Request{Start: 0, End: 400})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []float64{100, 300}, batches[0].Values)
	require.NoError(t, recovered.Close(ctx))
}
