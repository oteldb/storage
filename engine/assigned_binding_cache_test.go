package engine

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestAssignedBindingCacheExactProof(t *testing.T) {
	t.Parallel()
	cache := newAssignedBindingCache(4096)
	const fingerprint = signal.MetricSeriesID(123)
	alias := signal.MetricCollisionBit + 1
	raw := []byte("first descriptor")
	cache.remember(1, fingerprint, alias, raw)
	copy(raw, "next!")
	for _, test := range []struct {
		name    string
		lineage uint64
		raw     string
		want    signal.MetricSeriesID
	}{
		{"owned exact descriptor resolves to alias", 1, "first descriptor", alias},
		{"same fingerprint with different descriptor misses", 1, string(raw), 0},
		{"new lineage rejects old proof", 2, "first descriptor", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.want, cache.lookup(test.lineage, fingerprint, []byte(test.raw)))
		})
	}
}

func TestAssignedBindingCacheByteBudget(t *testing.T) {
	t.Parallel()
	const limit = 4096
	cache := newAssignedBindingCache(limit)
	raw := bytes.Repeat([]byte{1}, 256)
	for i := signal.MetricSeriesID(1); i <= 64; i++ {
		cache.remember(1, i, i, raw)
		cache.remember(1, i, i, raw)
	}
	cache.table.Load().entries.CleanUp()
	require.Positive(t, cache.sizeBytes())
	require.LessOrEqual(t, cache.sizeBytes(), int64(limit))
	require.Positive(t, cache.stats.Snapshot().Evictions)
	cache.close()
	require.Zero(t, cache.sizeBytes())
}

func TestAssignedBindingCacheAdmitsRepeatAfterFill(t *testing.T) {
	t.Parallel()
	cache := newAssignedBindingCache(4096)
	table := cache.table.Load()
	table.admitted.Store(table.limit)
	raw := []byte("descriptor")
	cache.remember(1, 123, 123, raw)
	require.Zero(t, cache.lookup(1, 123, raw))
	cache.remember(1, 123, 123, raw)
	require.Equal(t, signal.MetricSeriesID(123), cache.lookup(1, 123, raw))
	cache.close()
	cache.remember(1, 123, 123, raw)
	require.Zero(t, cache.lookup(1, 123, raw))
	require.Zero(t, cache.sizeBytes())
}
