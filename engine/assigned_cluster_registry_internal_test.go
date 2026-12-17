//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedPrivateRegistryRestoresFrozenSamples(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	writer, err := wal.Create(t.TempDir(), 0)
	require.NoError(t, err)
	e := New(Config{
		Backend: be, Prefix: "private-registry", SeparateSeries: true, DiskSeries: true,
		MetricSeriesChunks: true, PrivateSeriesBackend: true, WAL: writer,
		WriterID: "node", Term: func() uint64 { return 1 },
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 64 << 20, HeadRotationBytes: 8 << 20,
	})
	require.NoError(t, e.LoadPartsUnclaimed(ctx))
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

	s := stagedTestSeries("stable")
	for _, ts := range []int64{100, 200, 300} {
		ok, err := e.Append(s, ts, float64(ts))
		require.NoError(t, err)
		require.True(t, ok)
		if ts < 300 {
			e.mu.Lock()
			if ts == 200 {
				e.cfg.RetainedHeadIdentityBytes = 1
			}
			err := e.freezePressureGenerationLocked(ctx)
			e.cfg.RetainedHeadIdentityBytes = 0
			e.mu.Unlock()
			require.NoError(t, err)
		}
	}
	require.Nil(t, e.head.samples)
	require.Len(t, e.pressureGenerations, 2)
	require.NotNil(t, e.pressureGenerations[0].registry)
	require.Nil(t, e.pressureGenerations[1].registry)

	e.reattachPressureGenerations(ctx)
	require.Empty(t, e.pressureGenerations)
	require.Nil(t, e.head.samples)
	id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	require.Equal(t, []int64{100, 200, 300}, e.head.sampleBuffer(id).ts)

	require.NoError(t, e.Flush(ctx))
	require.Zero(t, e.HeadSampleCount())
	it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 300})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []int64{100, 200, 300}, batches[0].Timestamps)
}

func TestAssignedReplicaTrimsOrdinalBuffers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	writer, err := wal.Create(t.TempDir(), 0)
	require.NoError(t, err)
	term := uint64(1)
	e := New(Config{
		Backend: be, Prefix: "private-trim", SeparateSeries: true, DiskSeries: true,
		MetricSeriesChunks: true, PrivateSeriesBackend: true, WAL: writer,
		WriterID: "node", Term: func() uint64 { return term },
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 64 << 20, HeadRotationBytes: 8 << 20,
	})
	require.NoError(t, e.LoadPartsUnclaimed(ctx))
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	s := stagedTestSeries("stable")
	durable, err := e.Append(s, 100, 1)
	require.NoError(t, err)
	require.True(t, durable)
	require.NoError(t, e.Flush(ctx))

	term = 0
	id := signal.MetricFingerprint(s.AppendHashInput(nil))
	var payload bytes.Buffer
	w := wal.NewWriter(&payload)
	require.NoError(t, w.WriteMetricRegistration(id, s))
	require.NoError(t, w.WriteMetricSamples(id, []int64{100, 200}, []float64{1, 2}, nil))
	var batches replbatch.Sequencer
	require.NoError(t, e.ApplyReplicatedContext(replbatch.WithTag(ctx, batches.Next(2)), payload.Bytes()))
	e.mu.Lock()
	_, err = e.trimDiskReplicaLocked(ctx)
	e.mu.Unlock()
	require.NoError(t, err)
	require.Nil(t, e.head.samples)
	require.Equal(t, []int64{200}, e.head.sampleBuffer(assignedKey(id)).ts)
}
