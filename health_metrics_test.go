package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/obs/obstest"
	"github.com/oteldb/storage/signal"
)

func TestHealthMetricsByTenantAndPool(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mp, metrics := obstest.Provider(t)
	s, err := InMemory(WithMeterProvider(mp), WithTenant(tenantByService), WithMergeMemory(256<<20), WithFlushInterval(-1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close(context.Background())) })

	for _, tenant := range []string{"alpha", "beta"} {
		_, err := s.WriteLogs(ctx, logBatch(tenant, [3]any{1, 9, "body"}))
		require.NoError(t, err)
	}
	require.NoError(t, s.Admin().Flush(ctx, "alpha", signal.Log))
	s.recordPartShape(ctx)

	read := func(name string, want int64, labels ...string) {
		t.Helper()
		value, ok := metrics.Gauge(name, labels...)
		require.True(t, ok, "%s %v", name, labels)
		require.Equal(t, want, value, "%s %v", name, labels)
	}
	read("storage.tenant.engine.parts", 1, "tenant", "alpha", "signal", "log", "state", "total")
	read("storage.tenant.engine.parts", 0, "tenant", "beta", "signal", "log", "state", "total")
	read("storage.tenant.head.items", 0, "tenant", "alpha", "signal", "log")
	read("storage.tenant.head.items", 1, "tenant", "beta", "signal", "log")
	require.Equal(t, int64(1), metrics.Counter("storage.tenant.ingest.items", "tenant", "beta", "outcome", "accepted"))
	require.Equal(t, int64(1), metrics.Counter("storage.flush.total", "tenant", "alpha", "signal", "log"))

	release, ok := s.mergePool.TryAcquire(16 << 20)
	require.True(t, ok)
	defer release()
	read("storage.memory.pool.bytes", 192<<20, "pool", "merge", "state", "limit")
	read("storage.memory.pool.bytes", 16<<20, "pool", "merge", "state", "used")

	require.NoError(t, s.Close(ctx))
	_, ok = metrics.Gauge("storage.merge.concurrency.limit")
	require.False(t, ok, "closing unregisters the observable instruments")
}
