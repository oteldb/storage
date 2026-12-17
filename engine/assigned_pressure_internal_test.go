//go:build oteldb_metric_series_ids_64

package engine

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestAssignedStandalonePressureGenerations(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"without WAL", "with WAL"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				be, err := backendfile.New(t.TempDir())
				require.NoError(t, err)
				cfg := Config{
					Backend: be, Prefix: "assigned-pressure", DiskSeries: true, OOOWindow: 10,
					SeparateSeries: true, MetricSeriesChunks: true,
					AsyncPressureFlush: true, PressureGenerations: 2,
					ResidentHeadBytes: 1 << 20, HeadRotationBytes: SampleBytes,
				}
				var walDir string
				if name == "with WAL" {
					walDir = t.TempDir()
					cfg.WAL, err = wal.Create(walDir, 0)
					require.NoError(t, err)
				}
				e := New(cfg)
				require.NoError(t, e.LoadParts(ctx))
				require.True(t, e.fixedHeadRotation())
				require.False(t, e.commitOwnedRotation())
				require.NotNil(t, e.head.sampleRefs)
				registry := e.head.series

				unblock := make(chan struct{})
				finishFirst := sync.OnceFunc(func() { close(unblock) })
				defer finishFirst()
				firstEpoch := e.flushedEpoch + 1
				e.pressure.beforeBuild = func(epoch uint64) {
					if epoch == firstEpoch {
						<-unblock
					}
				}

				s := stagedTestSeries("pressure")
				raw := s.AppendHashInput(nil)
				result, err := e.AppendMetricBatchRuns([]int64{100}, []float64{1}, nil,
					func(dst []byte, _ int) []byte { return append(dst, raw...) },
					func(int) signal.Series { return s }, []MetricSeriesRun{{End: 1}}, AppendLimits{})
				require.NoError(t, err)
				require.Equal(t, 1, result.Accepted)
				synctest.Wait()
				require.Len(t, e.pressureGenerations, 1, "batch append wakes the first build")
				require.True(t, e.pressureGenerations[0].building)
				require.NotNil(t, e.pressureGenerations[0].registry)
				require.Same(t, registry, e.head.series)

				ok, err := e.Append(s, 200, 2)
				require.NoError(t, err)
				require.True(t, ok)
				synctest.Wait()
				require.Len(t, e.pressureGenerations, 2, "direct append wakes the next build")
				require.True(t, e.pressureGenerations[1].ready)
				require.NotNil(t, e.pressureGenerations[1].registry)
				require.Same(t, registry, e.head.series)
				require.Equal(t, firstEpoch+1, e.pressureGenerations[1].epoch)
				require.Zero(t, e.PartCount(), "the second build cannot publish ahead of the first")
				require.Equal(t, firstEpoch-1, e.flushedEpoch)

				if walDir != "" {
					var logged []int64
					require.NoError(t, wal.ReplayDir(walDir, wal.Handlers{
						OnMetricRegistration: func(_ signal.MetricSeriesID, got signal.Series) error {
							require.True(t, got.Equal(s))
							return nil
						},
						OnMetricSamples: func(_ signal.MetricSeriesID, ts []int64, _, _ []float64) error {
							logged = append(logged, ts...)
							return nil
						},
					}))
					require.Equal(t, []int64{100, 200}, logged)
				}
				it, err := e.Fetch(ctx, fetch.Request{Start: 0, End: 400, Matchers: []fetch.Matcher{
					{Name: []byte("__name__"), Match: func(v signal.Value) bool {
						return v.Kind() == signal.KindStr && string(v.Str()) == "pressure"
					}},
				}})
				require.NoError(t, err)
				batches, err := fetch.Drain(ctx, it)
				require.NoError(t, err)
				require.Len(t, batches, 1)
				require.Equal(t, []int64{100, 200}, batches[0].Timestamps)

				ok, err = e.Append(s, 300, 3)
				require.NoError(t, err)
				require.True(t, ok, "the current head accepts while both frozen slots are occupied")
				synctest.Wait()
				require.Len(t, e.pressureGenerations, 2)
				done := make(chan error, 1)
				go func() {
					_, err := e.Append(s, 400, 4)
					done <- err
				}()
				synctest.Wait()
				require.Empty(t, done, "the fourth append waits after the active head reaches its limit")

				finishFirst()
				synctest.Wait()
				require.NoError(t, <-done)
				require.NoError(t, e.Flush(ctx))
				ok, err = e.Append(s, 389, 5)
				require.NoError(t, err)
				require.False(t, ok, "drained generations must retain the newest watermark")
				require.NoError(t, e.Close(ctx))

				cfg.WAL = nil
				reopened := New(cfg)
				require.NoError(t, reopened.LoadParts(ctx))
				it, err = reopened.Fetch(ctx, fetch.Request{Start: 0, End: 500})
				require.NoError(t, err)
				batches, err = fetch.Drain(ctx, it)
				require.NoError(t, err)
				require.Len(t, batches, 1)
				require.Equal(t, []int64{100, 200, 300, 400}, batches[0].Timestamps)
				ok, err = reopened.Append(s, 389, 5)
				require.NoError(t, err)
				require.False(t, ok, "published watermarks must survive reopen")
				require.NoError(t, reopened.Close(ctx))
			})
		})
	}
}
