package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestAssignedBindingCacheExactProof(t *testing.T) {
	t.Parallel()
	cache := newAssignedBindingCache(64 << 10)
	const fingerprint = signal.MetricSeriesID(123)
	alias := signal.MetricCollisionBit + 1
	raw := benchSeries(1).AppendHashInput(nil)
	cache.remember(1, fingerprint, alias, raw)
	require.Equal(t, alias, cache.lookup(1, fingerprint, raw))
	require.Zero(t, cache.lookup(1, fingerprint, benchSeries(2).AppendHashInput(nil)))
	require.Zero(t, cache.lookup(2, fingerprint, raw))
	cache.close()
	cache.remember(1, fingerprint, alias, raw)
	require.Zero(t, cache.lookup(1, fingerprint, raw))
	require.Zero(t, cache.sizeBytes())
}

func TestAssignedBindingCacheBudget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                      string
		series, process, expected int64
	}{
		{"tested default at 14 GiB", 512 << 20, 14 << 30, 1 << 30},
		{"small node", 512 << 20, 1 << 30, 128 << 20},
		{"smaller series cache", 64 << 20, 14 << 30, 128 << 20},
		{"unknown process limit", 512 << 20, 0, 1 << 30},
		{"series cache disabled", -1, 14 << 30, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.expected, assignedBindingCacheBudget(tc.series, tc.process))
		})
	}
}
