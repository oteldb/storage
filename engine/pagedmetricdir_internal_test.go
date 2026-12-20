package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestMetricFetchUsesInlineDirectoryPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := newCanonicalTestEngine(Config{
		Backend: files, Prefix: "metric-page-fetch", DiskSeries: true, SeparateSeries: true,
		MetricSeriesChunks: true, MetricBlockRows: 4, DecodeBudget: NewDecodeBudget(2 << 20),
		DecodeCacheBytes: 1 << 20,
	})
	t.Cleanup(func() { require.NoError(t, e.Close(ctx)) })
	series := sparseChunkFixture(770)
	for i, s := range series {
		id := s.Hash()
		result, err := e.AppendBatch([]signal.SeriesID{id, id, id}, []int64{100, 101, 102},
			[]float64{float64(i), float64(i + 1), float64(i + 2)}, nil,
			func(int) signal.Series { return s }, AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, 3, result.Accepted)
	}
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	for _, column := range []string{colTs, colValue} {
		desc, ok := e.parts[0].reader.ColumnDescByName(column)
		require.True(t, ok)
		require.True(t, desc.PagedDir)
	}
	const selected = 500
	match := series[selected].Attributes[0].Value
	it, err := e.Fetch(ctx, fetch.Request{Start: 101, End: 102, Matchers: []fetch.Matcher{{
		Name: []byte("host"), Match: func(v signal.Value) bool { return v.Equal(match) },
	}}})
	require.NoError(t, err)
	defer it.Close()
	reader := it.(*fetchIter).plan.blockReaders[e.parts[0]]
	require.NotNil(t, reader)
	require.True(t, reader.pagedColumns[colTsID])
	require.True(t, reader.pagedColumns[colValID])
	require.Len(t, reader.pagedRanges, 1)

	got, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []int64{101, 102}, got[0].Timestamps)
	require.Equal(t, []float64{selected + 1, selected + 2}, got[0].Values)
}
