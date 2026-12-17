//go:build oteldb_metric_series_ids_64

package engine

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func TestAssignedPreparationOnlyCopiesHistoricalCandidates(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := New(Config{
		Backend: be, Prefix: "assigned-prepare", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, ResidentHeadBytes: 512 << 20,
	})
	require.NoError(t, e.LoadParts(ctx))
	t.Cleanup(func() { require.NoError(t, e.Close(context.WithoutCancel(ctx))) })

	historical := stagedTestSeries("historical")
	ok, err := e.Append(historical, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(ctx))

	resident := stagedTestSeries("resident")
	ok, err = e.Append(resident, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)

	const cold = minAssignedPreparePoints + 1
	descriptor := func(dst []byte, i int) []byte {
		if i == cold {
			return historical.AppendHashInput(dst)
		}
		return resident.AppendHashInput(dst)
	}
	prepared := e.prepareAssignedLookup(ctx, cold+2, descriptor, nil)
	require.NotNil(t, prepared)
	t.Cleanup(func() { prepared.release(&e.assignedLookups) })
	require.Len(t, prepared.probes, 1)
	require.Equal(t, cold, prepared.probes[0].point)
	raw := historical.AppendHashInput(nil)
	require.Equal(t, raw, prepared.raw)
	require.Equal(t, signal.MetricFingerprint(raw), prepared.probes[0].id)

	require.Nil(t, e.prepareAssignedLookup(ctx, cold, descriptor, nil))
	require.EqualValues(t, 1, e.assignedLookups.inFlight.Load())
}

func TestAssignedPreparationRechecksPublishedRoots(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		be, err := backendfile.New(t.TempDir())
		require.NoError(t, err)
		e := New(Config{
			Backend: be, Prefix: "assigned-prepare", DiskSeries: true,
			SeparateSeries: true, MetricSeriesChunks: true, OOOWindow: 10,
			ResidentHeadBytes: 512 << 20,
		})
		require.NoError(t, e.LoadParts(ctx))
		ok, err := e.Append(stagedTestSeries("initial"), 100, 1)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
		old := e.seriesTable

		series := stagedTestSeries("published-while-preparing")
		var times [minAssignedPreparePoints]int64
		var vals [len(times)]float64
		for i := range times {
			times[i] = 50
		}
		captured, proceed := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(proceed) })
		defer unblock()
		type result struct {
			got AppendResult
			err error
		}
		done := make(chan result, 1)
		var once sync.Once
		go func() {
			got, err := e.AppendMetricBatchRuns(times[:], vals[:], nil,
				func(dst []byte, _ int) []byte {
					once.Do(func() { close(captured); <-proceed })
					return series.AppendHashInput(dst)
				},
				func(int) signal.Series { return series },
				[]MetricSeriesRun{{End: len(times)}}, AppendLimits{})
			done <- result{got, err}
		}()
		<-captured
		require.EqualValues(t, 1, e.assignedLookups.inFlight.Load())

		ok, err = e.Append(series, 100, 1)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
		require.NotSame(t, old, e.seriesTable)
		unblock()

		r := <-done
		require.NoError(t, r.err)
		require.Zero(t, r.got.Accepted, "the newer catalog's watermark applies to every sample")
		require.EqualValues(t, 0, e.assignedLookups.inFlight.Load())
		require.NoError(t, e.Close(ctx))
	})
}
