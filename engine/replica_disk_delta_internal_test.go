package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

func TestReplicaRefreshUpdatesOnlyChangedSeries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := backend.Memory()
	cfg := Config{Backend: be, Prefix: "replica-delta", DiskSeries: true, OOOWindow: 10,
		SeparateSeries: true, PrivateSeriesBackend: true, MetricSeriesChunks: true}
	owner, replica := New(cfg), New(cfg)
	for i := range 12 {
		ok, err := owner.Append(benchSeries(i), 100, 1)
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.NoError(t, owner.Flush(ctx))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 12, replica.SeriesCount())
	membership := &replica.head.disk.bloom.segments[0].words[0]
	state := replica.head.disk
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Same(t, state, replica.head.disk)

	known, fresh := benchSeries(1), benchSeries(12)
	ok, err := replica.Append(known, 150, 2)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = owner.Append(known, 200, 3)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = owner.Append(fresh, 200, 4)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, owner.Flush(ctx))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 13, replica.SeriesCount())
	require.Same(t, membership, &replica.head.disk.bloom.segments[0].words[0])
	require.True(t, replica.head.disk.mayContain(fresh.Hash()))

	ok, err = replica.Append(known, 189, 5)
	require.NoError(t, err)
	require.False(t, ok, "the added part advanced the resident series watermark")

	// Replace one part with a newer part that only carries their shared series.
	droppedPart := owner.parts[len(owner.parts)-1].prefix
	ok, err = owner.Append(known, 300, 6)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, owner.Flush(ctx))
	ix, version, err := bucketindex.LoadVersioned(ctx, be, owner.indexKey())
	require.NoError(t, err)
	require.Len(t, ix.Entries, 3)
	for i, entry := range ix.Entries {
		if entry.Prefix == droppedPart {
			ix.Entries = append(ix.Entries[:i], ix.Entries[i+1:]...)
			break
		}
	}
	require.Len(t, ix.Entries, 2)
	ix.Generation.Counter++
	_, err = ix.Save(ctx, be, owner.indexKey(), version)
	require.NoError(t, err)
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 12, replica.SeriesCount())
	require.EqualValues(t, 1, replica.head.disk.removedIDs)
	require.Same(t, membership, &replica.head.disk.bloom.segments[0].words[0])
	ok, err = replica.Append(known, 289, 7)
	require.NoError(t, err)
	require.False(t, ok, "replacing a part advances the watermark at the same time as it removes a series")
	require.Equal(t, 1, replica.HeadSampleCount())
	require.NoError(t, replica.CloseWAL())
	require.NoError(t, owner.CloseWAL())
}
