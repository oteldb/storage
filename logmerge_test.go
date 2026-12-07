package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
)

func TestLogMergeTenantScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	s, err := Open(ctx, Options{
		Backend: be, FlushInterval: -1, MergeMemoryBytes: -1,
		Tenant: tenantByService, LogMergeTenant: "archive",
		LogMerge: recordengine.LogMergeConfig{
			Small: recordengine.LogMergeTier{
				BodyChunkBytes: 256, BodyBloom: recordengine.BodyBloomPaged, BloomBudgetPercent: 100,
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close(context.Background())) })

	for _, tenant := range []signal.TenantID{"archive", "other"} {
		for part := range 3 {
			records := make([][3]any, 0, 200)
			for row := range 200 {
				id := part*200 + row + 1
				records = append(records, [3]any{id, 9, fmt.Sprintf(" archive body at position %d ", id)})
			}
			_, err := s.WriteLogs(ctx, logBatch(string(tenant), records...))
			require.NoError(t, err)
			require.NoError(t, s.Admin().Flush(ctx, tenant, signal.Log))
		}
		require.NoError(t, s.Admin().CompactNow(ctx, tenant, signal.Log))
		details, err := s.PartsDetailed(ctx, tenant, signal.Log)
		require.NoError(t, err)
		require.Len(t, details, 1)
		require.EqualValues(t, 600, details[0].Rows)
		require.Equal(t, tenant == "archive", details[0].OtherBytes["granule-bloom-directory-body.bin"] > 0)
	}
}
