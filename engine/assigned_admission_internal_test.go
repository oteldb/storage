//go:build oteldb_metric_series_ids_64

package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
)

func TestAssignedAdmissionUsesLatestStagedTimestamp(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"local", "grouped", "primary"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			be, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			e := New(Config{
				Backend: be, Prefix: "assigned-admission", DiskSeries: true,
				MetricSeriesChunks: true, SeparateSeries: true, OOOWindow: 15,
			})
			require.NoError(t, e.LoadParts(t.Context()))
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

			s := stagedTestSeries("counter")
			raw := s.AppendHashInput(nil)
			primary := assignedKey(signal.MetricFingerprint(raw))
			// Occupy the fingerprint to force an alias without searching for a hash collision.
			e.head.register(series.Entry{ID: primary, Series: stagedTestSeries("different series")})

			appendSamples := func(ts []int64, limits AppendLimits) AppendResult {
				t.Helper()
				values := make([]float64, len(ts))
				if name == "primary" {
					payload := primaryPayload(t, seriesRun(s, ts, values))
					result, err := e.ApplyPrimaryLocal(t.Context(), payload, limits)
					require.NoError(t, err)
					return result
				}
				var runs []MetricSeriesRun
				if name == "grouped" {
					runs = []MetricSeriesRun{{End: len(ts)}}
				}
				var comparisons int
				result, err := e.AppendMetricBatchRuns(ts, values, nil,
					func(dst []byte, _ int) []byte {
						comparisons++
						return append(dst, raw...)
					},
					func(int) signal.Series { return s }, runs, limits)
				require.NoError(t, err)
				want := len(ts)
				if name == "grouped" {
					want = 1
					if limits.EnforceMinTimestamp {
						want++
					}
				}
				require.Equal(t, want, comparisons)
				return result
			}

			require.Equal(t, AppendResult{Accepted: 2, RejectedRetention: 1, RejectedOOO: 1},
				appendSamples([]int64{50, 100, 130, 110}, AppendLimits{EnforceMinTimestamp: true, MinTimestamp: 90}))
			require.Equal(t, AppendResult{Accepted: 2, RejectedOOO: 1},
				appendSamples([]int64{140, 180, 160}, AppendLimits{}))

			require.Len(t, e.head.samples, 1)
			for id, buf := range e.head.samples {
				require.GreaterOrEqual(t, id.Lo, uint64(signal.MetricCollisionBit))
				require.Equal(t, []int64{100, 130, 140, 180}, buf.ts)
			}
		})
	}
}

func TestAssignedSeriesRunsPreserveOverflowAndCounterStarts(t *testing.T) {
	t.Parallel()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := New(Config{Backend: be, Prefix: "assigned-runs", DiskSeries: true,
		MetricSeriesChunks: true, SeparateSeries: true})
	require.NoError(t, e.LoadParts(t.Context()))
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

	known := stagedTestSeries("known")
	excess := stagedTestSeries("excess")
	overflow := stagedTestSeries("overflow")
	ok, err := e.Append(known, 10, 5)
	require.NoError(t, err)
	require.True(t, ok)

	run := []MetricSeriesRun{{Start: 0, End: 3}, {Start: 3, End: 5}}
	var comparisons int
	identity := func(i int) signal.Series {
		if i < 3 {
			return excess
		}
		return known
	}
	descriptor := func(dst []byte, i int) []byte {
		comparisons++
		return identity(i).AppendHashInput(dst)
	}
	result, err := e.AppendMetricBatchRuns(
		[]int64{12, 13, 14, 30, 40}, []float64{1, 2, 3, 5, 6}, nil, descriptor, identity, run,
		AppendLimits{MaxSeriesSoft: 1, Overflow: func(signal.Series) signal.Series { return overflow },
			CounterStarts: []int64{0, 0, 0, 20, 20}},
	)
	require.NoError(t, err)
	require.Equal(t, AppendResult{Accepted: 5, Overflowed: 3}, result)
	require.Equal(t, 4, comparisons)
	require.Len(t, e.head.samples, 2)
	overflowID := assignedKey(signal.MetricFingerprint(overflow.AppendHashInput(nil)))
	knownID := assignedKey(signal.MetricFingerprint(known.AppendHashInput(nil)))
	require.Equal(t, []int64{12, 13, 14}, e.head.samples[overflowID].ts)
	require.Equal(t, []int64{10, 20, 30, 40}, e.head.samples[knownID].ts)
	require.Equal(t, []float64{5, 0, 5, 6}, e.head.samples[knownID].values)
}
