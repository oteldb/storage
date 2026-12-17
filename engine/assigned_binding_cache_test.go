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
