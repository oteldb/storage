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
	for _, name := range []string{"local", "primary"} {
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
				result, err := e.AppendMetricBatch(ts, values, nil,
					func(dst []byte, _ int) []byte { return append(dst, raw...) },
					func(int) signal.Series { return s }, limits)
				require.NoError(t, err)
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
