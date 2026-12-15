package bucketindex_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/signal"
)

func TestAssignedMetricCatalogPreservesCollisionMark(t *testing.T) {
	t.Parallel()

	ix := bucketindex.Index{MetricFeatures: bucketindex.MetricFeatureAssignedIDs}
	for _, mark := range []signal.MetricSeriesID{0, signal.MetricCollisionBit + 123} {
		ix.MetricCollisionHighWater = mark
		raw := ix.AppendBinary(nil)
		decoded, err := bucketindex.Decode(raw)
		require.NoError(t, err)
		require.True(t, decoded.HasSeparateSeries())
		require.Equal(t, &ix, decoded)
		_, err = bucketindex.Decode(raw[:len(raw)-1])
		require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	}
	ix.MetricCollisionHighWater = 123
	_, err := bucketindex.Decode(ix.AppendBinary(nil))
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	ix.MetricCollisionHighWater = signal.MetricCollisionBit
	ix.MetricRefHighWater = 42
	_, err = bucketindex.Decode(ix.AppendBinary(nil))
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
}
