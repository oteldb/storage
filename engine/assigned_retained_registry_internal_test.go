//go:build oteldb_metric_series_ids_64

package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedRetainedRegistryAcrossCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	dir := t.TempDir()
	writer, err := wal.Create(dir, 0)
	require.NoError(t, err)
	cfg := Config{
		Backend: files, Prefix: "retained-assigned-wal", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, OOOWindow: 10,
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 16 << 20, HeadRotationBytes: 1 << 20, WAL: writer,
	}
	e := New(cfg)
	require.NoError(t, e.LoadParts(ctx))
	t.Cleanup(func() { _ = e.CloseWAL() })

	s := stagedTestSeries("retained")
	ok, err := e.Append(s, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	registry := e.head.series
	key := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	ref, exists := registry.Ref(key)
	require.True(t, exists)
	require.Nil(t, e.head.samples)

	require.NoError(t, e.Flush(ctx))
	require.Same(t, registry, e.head.series)
	require.True(t, e.head.descriptorProofs.has(ref))
	require.Zero(t, e.HeadSampleCount())

	ok, err = e.Append(s, 89, 2)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = e.Append(s, 200, 3)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = e.Append(s, 210, 4)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.CloseWAL())

	cfg.WAL = nil
	recovered := New(cfg)
	require.NoError(t, recovered.LoadParts(ctx))
	require.NoError(t, recovered.Replay(ctx, dir))
	t.Cleanup(func() { require.NoError(t, recovered.CloseWAL()) })

	it, err := recovered.Fetch(ctx, fetch.Request{Start: 0, End: 300, Matchers: []fetch.Matcher{
		{Name: []byte("__name__"), Match: func(v signal.Value) bool {
			return v.Kind() == signal.KindStr && string(v.Str()) == "retained"
		}},
	}})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.True(t, recovered.head.series.Has(key))
	require.Nil(t, recovered.head.samples)
	require.Equal(t, s.Hash(), batches[0].ID)
	require.Equal(t, []int64{100, 200, 210}, batches[0].Timestamps)
	require.Equal(t, []float64{1, 3, 4}, batches[0].Values)
}

func TestAssignedRetainedRegistryHonorsBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := New(Config{
		Backend: files, Prefix: "retained-assigned-bound", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, OOOWindow: 10,
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 16 << 20, HeadRotationBytes: 1 << 20, RetainedHeadIdentityBytes: 1,
	})
	require.NoError(t, e.LoadParts(ctx))
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

	s := stagedTestSeries("bound")
	registry := e.head.series
	ok, err := e.Append(s, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(ctx))
	require.NotSame(t, registry, e.head.series)
	require.NotNil(t, e.head.sampleRefs)
	require.Zero(t, e.HeadSampleCount())

	ok, err = e.Append(s, 89, 2)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = e.Append(s, 200, 3)
	require.NoError(t, err)
	require.True(t, ok)
}
