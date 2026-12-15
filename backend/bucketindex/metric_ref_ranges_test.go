package bucketindex_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

func metricSeriesRangeIndex() *bucketindex.Index {
	return &bucketindex.Index{
		SeriesRoots:        []bucketindex.SeriesRoot{seriesRoot("series/active", 1)},
		RetiredSeriesRoots: []bucketindex.SeriesRoot{seriesRoot("series/retired", 2)},
		MetricRefHighWater: math.MaxUint64,
		MetricSeriesRanges: []bucketindex.MetricSeriesRange{
			{Root: "series/active", First: math.MaxUint64 - 2, Count: 3},
			{Root: "series/retired", First: 1, Count: 7},
		},
	}
}

func TestMetricSeriesRangeCatalog(t *testing.T) {
	t.Parallel()

	ix := metricSeriesRangeIndex()
	encoded := ix.AppendBinary(nil)
	require.EqualValues(t, 13, encoded[2])
	decoded, err := bucketindex.Decode(encoded)
	require.NoError(t, err)
	require.Equal(t, ix, decoded)
	require.Equal(t, encoded, decoded.AppendBinary(nil))

	v12 := bytes.Clone(encoded)
	v12[2] = 12
	_, err = bucketindex.Decode(v12)
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	for i := range encoded {
		_, err := bucketindex.Decode(encoded[:i])
		require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	}
}

func TestMetricSeriesRangeCatalogRejectsInvalidBindings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*bucketindex.Index)
	}{
		{"missing root", func(ix *bucketindex.Index) { ix.RetiredSeriesRoots = nil }},
		{"duplicate root", func(ix *bucketindex.Index) { ix.MetricSeriesRanges[1].Root = "series/active" }},
		{"outside high water", func(ix *bucketindex.Index) { ix.MetricRefHighWater-- }},
		{"zero count", func(ix *bucketindex.Index) { ix.MetricSeriesRanges[0].Count = 0 }},
		{"zero reference", func(ix *bucketindex.Index) { ix.MetricSeriesRanges[1].First = 0 }},
		{"overlap", func(ix *bucketindex.Index) { ix.MetricSeriesRanges[0].First = 5 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ix := metricSeriesRangeIndex()
			tc.change(ix)
			_, err := bucketindex.Decode(ix.AppendBinary(nil))
			require.ErrorIs(t, err, bucketindex.ErrCorrupt)
			_, err = ix.Save(t.Context(), backend.Memory(), "index", backend.VersionAbsent)
			require.ErrorIs(t, err, bucketindex.ErrCorrupt)
		})
	}
}

func TestPrivateMetricRangesReuseNumbersAcrossTerms(t *testing.T) {
	t.Parallel()

	ix := metricSeriesRangeIndex()
	ix.MetricFeatures = bucketindex.MetricFeatureSharedSeries
	ix.MetricRefHighWater = 7
	ix.MetricSeriesRanges[0].First, ix.MetricSeriesRanges[0].Term = 1, 3
	ix.MetricSeriesRanges[1].Term = 2
	raw := ix.AppendBinary(nil)
	require.EqualValues(t, 14, raw[2])
	decoded, err := bucketindex.Decode(raw)
	require.NoError(t, err)
	require.Equal(t, ix, decoded)
	require.Len(t, ix.SeriesDependencies(), 2)

	ix.MetricSeriesRanges[1].Term = 3
	_, err = bucketindex.Decode(ix.AppendBinary(nil))
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
	_, err = bucketindex.MergeMetricSeriesRanges(ix.MetricSeriesRanges, decoded.MetricSeriesRanges)
	require.ErrorIs(t, err, bucketindex.ErrCorrupt)
}
