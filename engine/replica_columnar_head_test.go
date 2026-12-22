//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type replicaColumnarFixture struct {
	owner, replica *Engine
	term           atomic.Uint64
	files          *cpuFixtureFile
}

func newReplicaColumnarFixture(tb testing.TB, compact bool) *replicaColumnarFixture {
	tb.Helper()
	return newReplicaColumnarFixtureWithCache(tb, compact, 64<<20)
}

func newReplicaColumnarFixtureWithCache(tb testing.TB, compact bool, cache int64) *replicaColumnarFixture {
	tb.Helper()
	dir := tb.TempDir()
	files, err := file.New(filepath.Join(dir, "parts"))
	require.NoError(tb, err)
	measured := &cpuFixtureFile{File: files}
	cfg := Config{
		Backend: backend.Cached(measured, cache), Prefix: "replica-columns",
		DiskSeries: true, SeparateSeries: true, PrivateSeriesBackend: true, MetricSeriesChunks: true,
		AsyncPressureFlush: true, PressureGenerations: 2, ResidentHeadBytes: 512 << 20, HeadRotationBytes: 128 << 20,
		OOOWindow: 10,
	}
	open := func(id string, term func() uint64) *Engine {
		tb.Helper()
		w, err := wal.Create(filepath.Join(dir, id), 0)
		require.NoError(tb, err)
		conf := cfg
		conf.Term, conf.WriterID, conf.WAL = term, id, w
		e := New(conf)
		tb.Cleanup(func() { require.NoError(tb, e.CloseWAL()) })
		require.NoError(tb, e.LoadPartsUnclaimed(tb.Context()))
		require.NotNil(tb, e.head.buffers.columns)
		return e
	}
	f := &replicaColumnarFixture{files: measured}
	f.owner = open("owner", func() uint64 { return 7 })
	f.replica = open("replica", f.term.Load)
	if !compact {
		f.replica.head.buffers.columns = nil
	}
	return f
}

func (f *replicaColumnarFixture) write(tb testing.TB, n int, times []int64, values []float64, weights []float64) ([]byte, context.Context) {
	tb.Helper()
	var raw bytes.Buffer
	writer := wal.NewWriter(&raw)
	for i := range n {
		identity := benchSeries(i)
		id := identity.Hash()
		require.NoError(tb, writer.WriteSeries(id, identity))
		if weights != nil {
			require.NoError(tb, writer.WriteSamplesSF(id, times, values, weights))
		} else {
			require.NoError(tb, writer.WriteSamples(id, times, values))
		}
	}
	ctx := tb.Context()
	wire, result, tag, err := f.owner.ApplyPrimaryTagged(ctx, raw.Bytes(), AppendLimits{})
	require.NoError(tb, err)
	require.Equal(tb, n*len(times), result.Accepted)
	return wire, replbatch.WithTag(ctx, tag)
}

func TestReplicaColumnarHeadTrimsPrefixAndPromotes(t *testing.T) {
	t.Parallel()
	f := newReplicaColumnarFixture(t, true)
	durable, durableCtx := f.write(t, 1, []int64{100, 101}, []float64{1, 2}, nil)
	require.NoError(t, f.replica.ApplyReplicatedContext(durableCtx, durable))
	require.NoError(t, f.owner.Flush(t.Context()))
	tail, tailCtx := f.write(t, 1, []int64{102, 103}, []float64{3, 4}, nil)
	require.NoError(t, f.replica.ApplyReplicatedContext(tailCtx, tail))

	s := benchSeries(0)
	id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	before := f.replica.head.sampleRun(id)
	require.Nil(t, before.buffer)
	require.EqualValues(t, 4, before.column.count)
	require.NoError(t, f.replica.RefreshReplica(t.Context()))
	after := f.replica.head.sampleRun(id)
	require.Same(t, before.column.page, after.column.page)
	require.Equal(t, before.column.start+2, after.column.start, "trim advances the view without copying the tail")
	require.Equal(t, []int64{102, 103}, after.view().ts)
	require.Equal(t, []float64{3, 4}, after.view().values)
	require.Equal(t, 2, f.replica.HeadSampleCount())

	f.term.Store(8)
	require.NoError(t, f.replica.Flush(t.Context()))
	require.Zero(t, f.replica.HeadSampleCount())
	it, err := f.replica.Fetch(t.Context(), fetch.Request{Start: 100, End: 104})
	require.NoError(t, err)
	batches, err := fetch.Drain(t.Context(), it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []float64{1, 2, 3, 4}, batches[0].Values)
}

func TestReplicaColumnarHeadTrimsHolesAndReusesSlots(t *testing.T) {
	t.Parallel()
	f := newReplicaColumnarFixture(t, true)
	f.write(t, 1, []int64{100, 102}, []float64{1, 3}, nil)
	require.NoError(t, f.owner.Flush(t.Context()))
	_, lateCtx := f.write(t, 1, []int64{101, 103}, []float64{2, 4}, nil)
	s := benchSeries(0)
	raw := signal.MetricFingerprint(s.AppendHashInput(nil))
	id := assignedKey(raw)
	var full bytes.Buffer
	writer := wal.NewWriter(&full)
	require.NoError(t, writer.WriteMetricRegistration(raw, s))
	require.NoError(t, writer.WriteMetricSamples(raw, []int64{100, 101, 102, 103}, []float64{1, 2, 3, 4}, nil))
	require.NoError(t, f.replica.ApplyReplicatedContext(lateCtx, full.Bytes()))
	h := f.replica.head
	initial := h.sampleRun(id).column
	require.NoError(t, f.replica.RefreshReplica(t.Context()))
	require.Nil(t, h.sampleRun(id).buffer)
	require.Equal(t, initial.start+1, h.sampleRun(id).column.start)
	require.Equal(t, []int64{101, 103}, h.sampleRun(id).view().ts)
	require.Equal(t, []float64{2, 4}, h.sampleRun(id).view().values)
	next, nextCtx := f.write(t, 1, []int64{104, 105}, []float64{5, 6}, nil)
	require.NoError(t, f.replica.ApplyReplicatedContext(nextCtx, next))
	require.Nil(t, h.sampleRun(id).buffer, "append reuses the allocation after compacting its live range")
	require.Equal(t, []float64{2, 4, 5, 6}, h.sampleRun(id).view().values)
	require.NoError(t, f.owner.Flush(t.Context()))
	require.NoError(t, f.replica.RefreshReplica(t.Context()))
	require.Zero(t, f.replica.HeadSampleCount())
	require.NotNil(t, h.buffers.columns)
	require.Zero(t, h.buffers.columns.rows)
	require.Empty(t, h.sampleRefs)
	weighted, weightedCtx := f.write(t, 1, []int64{106, 107}, []float64{7, 8}, []float64{2, 4})
	require.NoError(t, f.replica.ApplyReplicatedContext(weightedCtx, weighted))
	require.Equal(t, []float64{2, 4}, h.sampleRun(id).buffer.weights())
	require.Len(t, h.sampleRefs, 1)
}

func TestReplicaColumnarTrimRechecksReusedRun(t *testing.T) {
	t.Parallel()
	f := newReplicaColumnarFixture(t, true)
	wire, tagged := f.write(t, 1, []int64{100, 101}, []float64{1, 2}, nil)
	require.NoError(t, f.replica.ApplyReplicatedContext(tagged, wire))
	h := f.replica.head
	s := benchSeries(0)
	id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	ref, _ := h.series.Ref(id)
	var capture replicaTrimCapture
	capture.fill(h, 0, 1, func(int) signal.SeriesID { return id })
	capture.work[0].supported, capture.work[0].proofCount = true, 2
	capture.rows[0].seen = true
	capture.work[0].keep = capture.shortRuns[0].kept(2, capture.rows)
	slot := h.stateRefs[ref]
	loc := h.buffers.columns.location(slot)
	h.buffers.columns.trim(slot, 0)
	require.True(t, h.buffers.columns.put(slot, []int64{100, 101}, []float64{9, 2}))
	require.Equal(t, loc, h.buffers.columns.location(slot), "the recycled slot has the same location and length")

	capture.apply(h)
	require.Equal(t, []float64{9, 2}, h.sampleRun(id).view().values)
	require.EqualValues(t, 2*SampleBytes, h.bytes)
}

func TestReplicaColumnarHeadResumesBeforeCleanup(t *testing.T) {
	t.Parallel()
	f := newReplicaColumnarFixture(t, true)
	first, firstCtx := f.write(t, 1, []int64{100}, []float64{1}, nil)
	next, nextCtx := f.write(t, 1, []int64{101}, []float64{2}, nil)
	require.NoError(t, f.replica.ApplyReplicatedContext(firstCtx, first))
	h := f.replica.head
	s := benchSeries(0)
	id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	ref, _ := h.series.Ref(id)
	columns, slot := h.buffers.columns, h.stateRefs[ref]

	h.bytes -= int64(columns.trim(slot, 0)) * SampleBytes
	require.Zero(t, f.replica.HeadSampleCount())
	require.NoError(t, f.replica.ApplyReplicatedContext(nextCtx, next))
	require.Equal(t, []uint32{ref}, h.sampleRefs)
	require.Equal(t, []int64{101}, h.sampleRun(id).view().ts)

	columns.recycle()
	require.Zero(t, columns.location(slot))
	require.True(t, columns.put(slot, []int64{102}, []float64{3}))
	require.Equal(t, []int64{102}, columns.at(slot).view().ts)
}

func BenchmarkReplicaColumnarTrim(b *testing.B) {
	for _, mode := range []struct {
		name    string
		compact bool
	}{{"dense", false}, {"columnar", true}} {
		for _, path := range []string{"append", "apply-proof", "disk"} {
			b.Run(path+"/"+mode.name, func(b *testing.B) {
				benchmarkReplicaColumnarTrim(b, mode.compact, path)
			})
		}
	}
}

func benchmarkReplicaColumnarTrim(b *testing.B, compact bool, path string) {
	b.Helper()
	const n = 8192
	f := newReplicaColumnarFixture(b, compact)
	before, beforeCtx := f.write(b, n, []int64{100, 101}, []float64{1, 2}, nil)
	require.NoError(b, f.owner.Flush(b.Context()))
	after, afterCtx := f.write(b, n, []int64{102, 103}, []float64{3, 4}, nil)
	require.NoError(b, f.replica.LoadPartsReadOnly(b.Context()))
	e, h := f.replica, f.replica.head
	columns := h.buffers.columns
	var prepared, resident int64
	captures := make([]replicaTrimCapture, (n+replicaTrimBatchSeries-1)/replicaTrimBatchSeries)
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		h.memory.release()
		columns.recycle()
		h.buffers = headBuffers{columns: columns}
		h.sampleRefs = h.sampleRefs[:0]
		h.bytes, h.replicaTrimmedBytes, h.bufferedKnown = 0, 0, false
		if path == "append" {
			b.StartTimer()
		}
		if err := e.ApplyReplicatedContext(beforeCtx, before); err != nil {
			b.Fatal(err)
		}
		if err := e.ApplyReplicatedContext(afterCtx, after); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		prepared = replicaColumnarSampleBytes(h, true)
		switch path {
		case "apply-proof":
			next, count := 0, h.series.Len()
			idAt := h.series.View().ID
			for i := range captures {
				capture := &captures[i]
				next, _ = capture.fill(h, next, count, idAt)
				for j := range capture.work {
					w := &capture.work[j]
					w.supported, w.proofCount = true, w.rowCount
					capture.rows[w.offset].seen, capture.rows[w.offset+1].seen = true, true
					if w.shortRun != 0 {
						proofs := capture.rows[w.offset : w.offset+w.rowCount]
						w.keep = capture.shortRuns[w.shortRun-1].kept(w.rowCount, proofs)
					}
				}
			}
			require.Equal(b, count, next)
			b.StartTimer()
			for i := range captures {
				captures[i].apply(h)
			}
			b.StopTimer()
			require.EqualValues(b, 2*n*SampleBytes, h.bytes)
		case "disk":
			b.StartTimer()
			e.mu.Lock()
			_, err := e.trimDiskReplicaLocked(b.Context())
			e.mu.Unlock()
			b.StopTimer()
			require.NoError(b, err)
			resident = replicaColumnarSampleBytes(h, false)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(prepared), "head-before-B")
	if path == "disk" {
		b.ReportMetric(float64(resident), "head-after-B")
		require.Equal(b, 2*n, e.HeadSampleCount())
	}
}

func replicaColumnarSampleBytes(h *head, beforeTrim bool) int64 {
	n := h.sampleRegistrationBytes()
	if columns := h.buffers.columns; columns != nil {
		n += columns.rows * SampleBytes
	}
	for p := h.memory.headers; p != nil; p = p.next {
		n += memsize.Of[sampleHeaderPage]()
	}
	for p := h.memory.numeric; p != nil; p = p.next {
		n += memsize.Of[sampleNumericPage]()
	}
	// In this fixture, the second two-point append grows each dense run out of the
	// initial arena. Exact trim repacks the dense tails into a fresh arena.
	if beforeTrim && h.buffers.columns == nil {
		for _, run := range h.sampleRuns {
			buf := run.buffer
			n += int64(cap(buf.ts))*memsize.Of[int64]() + int64(cap(buf.values))*memsize.Of[float64]()
		}
	}
	return n
}
