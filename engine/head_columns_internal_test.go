//go:build oteldb_metric_series_ids_64

package engine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func newColumnarHeadFixture(tb testing.TB) *Engine {
	tb.Helper()
	files, err := backendfile.New(tb.TempDir())
	require.NoError(tb, err)
	e := New(Config{
		Backend: files, Prefix: "columnar", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, OOOWindow: 10,
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 512 << 20, HeadRotationBytes: 128 << 20,
	})
	require.NotNil(tb, e.head.buffers.columns)
	require.NoError(tb, e.LoadParts(tb.Context()))
	tb.Cleanup(func() { require.NoError(tb, e.CloseWAL()) })
	return e
}

func TestColumnarHeadPromotionAndFlush(t *testing.T) {
	t.Parallel()
	e := newColumnarHeadFixture(t)
	short, weighted, dense := stagedTestSeries("short"), stagedTestSeries("weighted"), stagedTestSeries("dense")
	appendRun := func(s signal.Series, times []int64, values, weights []float64, wantRejected int) {
		t.Helper()
		raw := s.AppendHashInput(nil)
		res, err := e.AppendMetricBatchRuns(times, values, weights,
			func(dst []byte, _ int) []byte { return append(dst, raw...) },
			func(int) signal.Series { return s }, []MetricSeriesRun{{End: len(times)}}, AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, len(times)-wantRejected, res.Accepted)
	}
	for i, ts := range []int64{100, 103, 101, 105} {
		appendRun(short, []int64{ts}, []float64{float64(i + 1)}, nil, 0)
	}
	appendRun(short, []int64{90}, []float64{99}, nil, 1)
	appendRun(weighted, []int64{100}, []float64{2}, nil, 0)
	appendRun(weighted, []int64{101}, []float64{3}, []float64{2}, 0)
	appendRun(dense, []int64{100, 101, 102, 103}, []float64{1, 2, 3, 4}, nil, 0)
	appendRun(dense, []int64{104}, []float64{5}, nil, 0)

	runFor := func(s signal.Series) headSampleRun {
		return e.head.sampleRun(assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil))))
	}
	require.EqualValues(t, 4, runFor(short).column.count)
	require.Nil(t, runFor(short).buffer)
	require.Equal(t, []float64{1, 2}, runFor(weighted).buffer.weights())
	require.Len(t, runFor(dense).buffer.ts, 5)
	require.Len(t, e.head.sampleRefs, 3)
	require.Equal(t, 11, e.HeadSampleCount())

	type samples struct {
		times           []int64
		values, weights []float64
	}
	query := func() map[signal.SeriesID]samples {
		t.Helper()
		it, err := e.Fetch(t.Context(), fetch.Request{Start: 0, End: 200})
		require.NoError(t, err)
		rows, err := fetch.Drain(t.Context(), it)
		require.NoError(t, err)
		out := make(map[signal.SeriesID]samples)
		for _, row := range rows {
			out[row.ID] = samples{row.Timestamps, row.Values, row.ScaleFactors}
		}
		return out
	}
	before := query()
	require.Len(t, before, 3)
	require.NoError(t, e.Flush(t.Context()))
	require.Zero(t, e.HeadSampleCount())
	after := query()
	require.Equal(t, before, after)
}

func freezeColumnarHead(tb testing.TB, e *Engine) *pressureGeneration {
	tb.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	require.Empty(tb, e.pressureGenerations)
	require.NoError(tb, e.freezePressureGenerationLocked(tb.Context()))
	return e.pressureGenerations[0]
}

func TestColumnarHeadRestoresSealedSamples(t *testing.T) {
	t.Parallel()
	e := newColumnarHeadFixture(t)
	s := stagedTestSeries("returning")
	appendPoint := func(ts int64, value float64) {
		t.Helper()
		ok, err := e.Append(s, ts, value)
		require.NoError(t, err)
		require.True(t, ok)
	}
	appendPoint(100, 1)
	frozen := freezeColumnarHead(t, e)
	require.EqualValues(t, 1, frozen.head.buffers.columns.rows)
	appendPoint(100, 2)
	appendPoint(101, 3)

	e.reattachPressureGenerations(t.Context())
	require.Len(t, e.head.sampleRefs, 1)
	require.Equal(t, 3, e.HeadSampleCount())
	run := e.head.sampleRun(assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil))))
	view := run.view()
	require.Equal(t, []int64{100, 100, 101}, view.ts)
	require.Equal(t, []float64{1, 2, 3}, view.values)
	require.NoError(t, e.Flush(t.Context()))
}

func TestColumnarHeadRemapsSlotsAfterPrune(t *testing.T) {
	t.Parallel()
	e := newColumnarHeadFixture(t)
	ok, err := e.Append(stagedTestSeries("already on disk"), 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(t.Context()))

	live := stagedTestSeries("buffered")
	ok, err = e.Append(live, 101, 2)
	require.NoError(t, err)
	require.True(t, ok)
	id := assignedKey(signal.MetricFingerprint(live.AppendHashInput(nil)))
	before := e.head.sampleRun(id).column
	require.NotNil(t, before.page)

	pruned, err := e.PruneIdentitiesWith(t.Context(), PruneOptions{Force: true})
	require.NoError(t, err)
	require.Equal(t, 1, pruned)
	after := e.head.sampleRun(id).column
	require.Same(t, before.page, after.page)
	require.Equal(t, []float64{2}, after.view().values)
	require.NoError(t, e.Flush(t.Context()))
}

func BenchmarkColumnarHeadEngine(b *testing.B) {
	for _, points := range []int{1, 4, 16} {
		const hosts = 1024
		seed := newCPUStorageInput(cpuFixtureOptions{hosts: hosts, points: 1}, 0)
		data := newCPUStorageInput(cpuFixtureOptions{hosts: hosts, points: points}, 1)
		for _, columnar := range []bool{false, true} {
			for _, phase := range []string{"append", "build"} {
				name := fmt.Sprintf("points=%d/columnar=%t/phase=%s", points, columnar, phase)
				b.Run(name, func(b *testing.B) {
					benchmarkColumnarHeadEngine(b, seed, data, columnar, phase)
				})
			}
		}
	}
}

func benchmarkColumnarHeadEngine(b *testing.B, seed, input *cpuStorageInput, columnar bool, phase string) {
	b.Helper()
	e := newColumnarHeadFixture(b)
	e.cfg.OOOWindow = 0 // The benchmark replays identical timestamps for each measured generation.
	pool := memlimit.NewPool(1 << 30)
	e.cfg.FlushAdmission, e.cfg.TryFlushAdmission = pool.Acquire, pool.TryAcquire
	if !columnar {
		e.head.buffers.columns = nil
	}
	require.NoError(b, seed.appendTo(e))
	require.NoError(b, e.Flush(b.Context()))
	// Prime the recycler with a generation of the same density as the timed work.
	require.NoError(b, input.appendTo(e))
	require.NoError(b, e.Flush(b.Context()))

	rows := len(input.ids)
	b.SetBytes(int64(rows) * SampleBytes)
	b.ReportAllocs()
	var resident int64
	for b.Loop() {
		if phase == "build" {
			b.StopTimer()
		}
		require.NoError(b, input.appendTo(e))
		if phase == "append" {
			b.StopTimer()
		}
		resident = e.head.sampleRegistrationBytes()
		if columns := e.head.buffers.columns; columns != nil {
			resident += columns.rows * SampleBytes
		}
		for p := e.head.memory.headers; p != nil; p = p.next {
			resident += memsize.Of[sampleHeaderPage]()
		}
		for p := e.head.memory.numeric; p != nil; p = p.next {
			resident += memsize.Of[sampleNumericPage]()
		}
		g := freezeColumnarHead(b, e)
		if phase == "build" {
			b.StartTimer()
		}
		buildBenchmarkGeneration(b, b.Context(), e, g, rows)
		if phase == "build" {
			b.StopTimer()
		}
		publishBenchmarkGeneration(b, b.Context(), e, rows)
		b.StartTimer()
	}
	b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "samples/s")
	b.ReportMetric(float64(resident), "head-sample-B")
}
