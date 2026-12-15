package bucketindex_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
)

func TestMetricCatalogVersion(t *testing.T) {
	t.Parallel()
	ix := bucketindex.Index{CompactMetricMetadata: true, SeriesRoots: []bucketindex.SeriesRoot{seriesRoot("series/a", 1)}}
	v11 := ix.AppendBinary(nil)
	require.Equal(t, byte(11), v11[2])
	ix.MetricFeatures = bucketindex.MetricFeaturePackedWAL
	v12 := ix.AppendBinary(nil)
	require.Equal(t, byte(12), v12[2])
	out, err := bucketindex.Decode(v12)
	require.NoError(t, err)
	require.Equal(t, &ix, out)
	require.Equal(t, v12, out.AppendBinary(nil))

	readerV11 := bytes.Clone(v12)
	readerV11[2] = 11
	_, err = bucketindex.Decode(readerV11)
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)

	for _, last := range []byte{0, byte(bucketindex.MetricFeaturePackedWAL), 0x7f, 0xff} {
		bad := bytes.Clone(v12)
		bad[len(bad)-1] = last
		_, err := bucketindex.Decode(bad)
		require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	}
}

func TestSharedSeriesFeatureSurvivesEmptyCatalog(t *testing.T) {
	t.Parallel()
	ix := bucketindex.Index{MetricFeatures: bucketindex.MetricFeatureSharedSeries}
	out, err := bucketindex.Decode(ix.AppendBinary(nil))
	require.NoError(t, err)
	require.True(t, out.HasSeparateSeries())
	require.Equal(t, ix.MetricFeatures, out.MetricFeatures)
	require.Empty(t, out.SeriesRoots)

	ix.CompactMetricMetadata = true
	_, err = bucketindex.Decode(ix.AppendBinary(nil))
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
}

func TestMetricRefHighWater(t *testing.T) {
	t.Parallel()
	var inline bucketindex.Index
	_, err := inline.ReserveMetricSeriesRefs(1)
	require.Error(t, err)
	for _, ix := range []*bucketindex.Index{
		{CompactMetricMetadata: true},
		{MetricFeatures: bucketindex.MetricFeatureSharedSeries},
	} {
		first, err := ix.ReserveMetricSeriesRefs(1 << 40)
		require.NoError(t, err)
		require.EqualValues(t, 1, first)
		encoded := ix.AppendBinary(nil)
		reloaded, err := bucketindex.Decode(encoded)
		require.NoError(t, err)
		require.Equal(t, ix, reloaded)
		require.Equal(t, encoded, reloaded.AppendBinary(nil))
		for i := 1; i <= 6; i++ {
			_, err := bucketindex.Decode(encoded[:len(encoded)-i])
			require.ErrorIs(t, err, bucketindex.ErrCorrupt)
		}
		first, err = reloaded.ReserveMetricSeriesRefs(3)
		require.NoError(t, err)
		require.EqualValues(t, (1<<40)+1, first)
		_, err = reloaded.ReserveMetricSeriesRefs(0)
		require.Error(t, err)
		_, err = reloaded.ReserveMetricSeriesRefs(math.MaxUint64)
		require.Error(t, err)
		require.EqualValues(t, (1<<40)+3, reloaded.MetricRefHighWater)
	}
}
