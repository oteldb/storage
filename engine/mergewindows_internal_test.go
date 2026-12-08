package engine

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestMergeWindowTiesAndWatermarks(t *testing.T) {
	t.Parallel()
	e := New(Config{Backend: backend.Memory(), Prefix: "windows", DiskSeries: true, MetricSeriesChunks: true})
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	const rows = mergeSmallSeries + mergeSeriesWindow
	series := benchSeries(1)
	for source := range 2 {
		for i := range rows {
			_, err := e.Append(series, int64(i+1), float64(i+rows*source))
			require.NoError(t, err)
		}
		require.NoError(t, e.Flush(t.Context()))
	}
	require.Equal(t, 2, e.PartCount())
	require.NoError(t, e.MergeWith(t.Context(), MergeOptions{RetainFrom: mergeSeriesWindow, Force: true}))
	out, err := e.Fetch(t.Context(), fetch.Request{Start: 1, End: rows})
	require.NoError(t, err)
	data, err := fetch.Drain(t.Context(), out)
	require.NoError(t, err)
	require.Len(t, data, 1)
	require.Len(t, data[0].Values, rows-mergeSeriesWindow+1)
	for i, ts := range data[0].Timestamps {
		require.Equal(t, int64(i+mergeSeriesWindow), ts)
		require.InDelta(t, float64(int(ts)-1+rows), data[0].Values[i], 0)
	}
}

func TestWeightedLongSeriesWindowedRollup(t *testing.T) {
	t.Parallel()

	for _, agg := range []signal.Aggregation{
		signal.AggLast, signal.AggFirst, signal.AggMin, signal.AggMax,
		signal.AggSum, signal.AggCount, signal.AggAvg,
	} {
		t.Run(agg.String(), func(t *testing.T) {
			t.Parallel()

			e := New(Config{Backend: backend.Memory(), Prefix: "weighted", DiskSeries: true, MetricSeriesChunks: true})
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
			series := benchSeries(1)
			const rows = 6144
			var oracle sampleMerge
			var covered int64
			for source := range 2 {
				ids := make([]signal.SeriesID, rows)
				ts, values, sf := make([]int64, rows), make([]float64, rows), make([]float64, rows)
				for i := range ids {
					ids[i] = series.Hash()
					ts[i] = int64(i*2 + source*(i%2))
					values[i] = float64((i+source*7)%101) - 50
					sf[i] = float64(i%3 + 1 + source)
				}
				result, err := e.AppendBatch(ids, ts, values, sf, func(int) signal.Series { return series }, AppendLimits{})
				require.NoError(t, err)
				require.Equal(t, rows, result.Accepted)
				require.NoError(t, e.Flush(t.Context()))
				oracle.add(ts, values, sf, nil, 5, math.MaxInt64)
				covered = max(covered, ts[len(ts)-1])
			}
			tiers := []DownsampleTier{{Before: 6144, Interval: 512, Agg: agg},
				{Before: 8192, Interval: 64, Agg: agg}}
			wantTs, wantValues, wantSF, _ := rollSeries(&oracle, tiers)
			require.True(t, windowedMergeInputs(e.parts, tiers))

			// Use the streaming builder directly so every aggregation sees the
			// same two inputs, independent of the compaction policy.
			out, err := e.compactStreamWithInputs(t.Context(), e.parts, 5, 0, rollupPlan{tiers: tiers}, MergeOptions{}, 0, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, out, 1)
			t.Cleanup(out[0].closeReaders)
			stream, err := newPartStream(t.Context(), out[0], defaultMergeReadWindow)
			require.NoError(t, err)
			defer stream.close()
			gotTs, gotValues, gotSF, err := stream.decodeRange(rowRange{end: out[0].rows()}, &rangeBuf{})
			require.NoError(t, err)
			require.Equal(t, wantTs, gotTs)
			require.Equal(t, wantValues, gotValues)
			require.True(t, sameWeights(wantSF, gotSF, len(gotTs)))
			w, ok, err := out[0].seriesWatermark(t.Context(), series.Hash())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, covered, w)
		})
	}
}
