//go:build oteldb_metric_series_ids_64

package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/obs/obstest"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedPrimaryWALReusesSameSegmentRegistration(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"local", "replicated"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			dir := t.TempDir()
			writer, err := wal.Create(dir, 1<<20)
			require.NoError(t, err)
			observed, metrics := obstest.New(t)
			cfg := Config{Backend: be, Prefix: "assigned-primary", DiskSeries: true,
				SeparateSeries: true, MetricSeriesChunks: true, WAL: writer, Obs: observed}
			e := New(cfg)
			require.NoError(t, e.LoadParts(ctx))
			s := stagedTestSeries("stable")

			ignoreSamples := func(signal.MetricSeriesID, []int64, []float64, []float64) error { return nil }

			var firstBytes int
			for _, timestamp := range []int64{100, 200, 300, 400} {
				if timestamp == 300 {
					_, err := writer.Seal(writer.Epoch() + 1)
					require.NoError(t, err)
				}
				before := writer.Size()
				payload := primaryPayload(t, seriesRun(s, []int64{timestamp}, []float64{1}))
				if name == "local" {
					got, err := e.ApplyPrimaryLocal(ctx, payload, AppendLimits{})
					require.NoError(t, err)
					require.Equal(t, 1, got.Accepted)
				} else {
					frames, got, _, err := e.ApplyPrimaryTagged(ctx, payload, AppendLimits{})
					require.NoError(t, err)
					require.Equal(t, 1, got.Accepted)
					registrations := 0
					require.NoError(t, wal.Replay(frames, wal.Handlers{
						OnMetricSamples: ignoreSamples,
						OnMetricRegistration: func(signal.MetricSeriesID, signal.Series) error {
							registrations++
							return nil
						},
					}))
					require.Equal(t, 1, registrations)
				}
				if timestamp == 100 {
					firstBytes = writer.Size() - before
				}
				if timestamp == 200 {
					returningBytes := writer.Size() - before
					require.Less(t, returningBytes, firstBytes)
					t.Logf("first point writes %d bytes, returning point writes %d bytes", firstBytes, returningBytes)
				}
			}
			require.NoError(t, e.CloseWAL())
			segments, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, segments, 2)
			var written int64
			for _, segment := range segments {
				raw, err := os.ReadFile(filepath.Join(dir, segment.Name()))
				require.NoError(t, err)
				registrations := 0
				require.NoError(t, wal.Replay(raw, wal.Handlers{
					OnMetricSamples: ignoreSamples,
					OnMetricRegistration: func(signal.MetricSeriesID, signal.Series) error {
						registrations++
						return nil
					},
				}))
				require.Equal(t, 1, registrations)
				written += int64(len(raw))
			}
			const bytesMetric = "storage.wal.assigned.bytes"
			require.Equal(t, written, metrics.Counter(bytesMetric))
			require.EqualValues(t, 2, metrics.Counter("storage.wal.assigned.registrations"))
			require.EqualValues(t, 4, metrics.Counter("storage.wal.assigned.samples"))
			require.EqualValues(t, 4, metrics.Counter("storage.wal.assigned.series_runs"))
			require.EqualValues(t, 2*len(s.AppendHashInput(nil)), metrics.Counter(bytesMetric, "component", "series_identity"))
			require.EqualValues(t, 2*8, metrics.Counter(bytesMetric, "component", "binding"))
			require.EqualValues(t, 4*8, metrics.Counter(bytesMetric, "component", "series_ref"))
			require.EqualValues(t, 4*2, metrics.Counter(bytesMetric, "component", "timestamp"))
			require.EqualValues(t, 4*8, metrics.Counter(bytesMetric, "component", "value"))
			require.EqualValues(t, 2, metrics.Counter("storage.wal.descriptors_omitted"))
			cfg.WAL = nil
			recovered := New(cfg)
			require.NoError(t, recovered.LoadParts(ctx))
			require.NoError(t, recovered.Replay(ctx, dir))
			id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
			require.Equal(t, []int64{100, 200, 300, 400}, recovered.head.sampleBuffer(id).ts)
			require.NoError(t, recovered.CloseWAL())
		})
	}
}
