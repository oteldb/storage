package engine

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/wal"
)

func TestCompactReplicaRequiresDictionaryAndAppliesAtomically(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	primary := separateCatalogEngine(be)
	primary.cfg.MetricSeriesReferences = true
	t.Cleanup(func() { require.NoError(t, primary.Close(context.WithoutCancel(ctx))) })
	var input bytes.Buffer
	writer := wal.NewWriter(&input)
	for i := range 64 {
		s := benchSeries(i)
		ok, err := primary.Append(s, 100, float64(i))
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, writer.WriteSeries(s.Hash(), s))
		require.NoError(t, writer.WriteSamples(s.Hash(), []int64{200}, []float64{float64(i)}))
	}
	require.NoError(t, primary.Flush(ctx))
	accepted, stat, err := primary.ApplyPrimary(input.Bytes(), AppendLimits{})
	require.NoError(t, err)
	require.Equal(t, 64, stat.Accepted)
	compact := primary.CompactReplicaWrite(accepted)
	require.NotEmpty(t, compact)
	require.Less(t, len(compact), len(accepted)/2)

	follower := separateCatalogEngine(be)
	t.Cleanup(func() { require.NoError(t, follower.CloseWAL()) })
	require.ErrorIs(t, follower.ApplyCompactReplicaWrite(ctx, compact), replbatch.ErrReferencesUnavailable)
	require.Zero(t, follower.HeadSampleCount())

	require.NoError(t, follower.LoadPartsReadOnly(ctx))
	torn := append(bytes.Clone(compact), 0)
	require.Error(t, follower.ApplyCompactReplicaWrite(ctx, torn))
	require.Zero(t, follower.HeadSampleCount())
	require.NoError(t, follower.ApplyCompactReplicaWrite(ctx, compact))
	require.Equal(t, 64, follower.HeadSampleCount())
	for i := range 64 {
		require.Equal(t, []int64{200}, headTS(follower.head, benchSeries(i)))
	}
}
