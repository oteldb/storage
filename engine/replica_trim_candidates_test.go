//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func replicaTrimFixtureFrames(tb testing.TB, count int, buffered, varied bool) []byte {
	tb.Helper()
	var raw bytes.Buffer
	writer := wal.NewWriter(&raw)
	for i := range count {
		s := benchSeries(i)
		ts, value := int64(100), float64(1)
		if varied {
			ts += int64(i % 4)
			value += float64(i)
		}
		if buffered {
			id := signal.MetricFingerprint(s.AppendHashInput(nil))
			require.NoError(tb, writer.WriteMetricRegistration(id, s))
			require.NoError(tb, writer.WriteMetricSamples(id, []int64{ts, 110}, []float64{value, 3}, nil))
		} else {
			id := s.Hash()
			require.NoError(tb, writer.WriteSeries(id, s))
			require.NoError(tb, writer.WriteSamples(id, []int64{ts}, []float64{value}))
		}
	}
	return raw.Bytes()
}

func newReplicaTrimCandidateFixture(tb testing.TB, headSeries, partSeries int, varied bool) (
	*replicaColumnarFixture, []byte, context.Context, []byte, context.Context,
) {
	tb.Helper()
	f := newReplicaColumnarFixtureWithCache(tb, true, 0)
	old, oldCtx := f.write(tb, headSeries, []int64{70}, []float64{5}, nil)
	require.NoError(tb, f.owner.Flush(tb.Context()))
	ctx := tb.Context()
	primary := replicaTrimFixtureFrames(tb, partSeries, false, varied)
	_, result, tag, err := f.owner.ApplyPrimaryTagged(ctx, primary, AppendLimits{})
	require.NoError(tb, err)
	require.Equal(tb, partSeries, result.Accepted)
	require.NoError(tb, f.owner.Flush(tb.Context()))
	require.NoError(tb, f.replica.LoadPartsReadOnly(tb.Context()))
	return f, replicaTrimFixtureFrames(tb, headSeries, true, varied), replbatch.WithTag(ctx, tag), old, oldCtx
}

func TestReplicaPartLedTrimSelectsSmallTimeOverlap(t *testing.T) {
	t.Parallel()
	f, input, tagged, _, _ := newReplicaTrimCandidateFixture(t, 24, 3, false)
	ctx := t.Context()
	e := f.replica
	require.NoError(t, e.ApplyReplicatedContext(tagged, input))
	e.mu.Lock()
	e.head.replicaTrim.dirty = false
	ids := e.partLedReplicaTrimIDs(ctx, e.readablePartsLocked())
	e.mu.Unlock()
	require.Len(t, ids, 3)
	require.NoError(t, e.RefreshReplica(ctx))
	require.Equal(t, 45, e.HeadSampleCount())

	it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 110})
	require.NoError(t, err)
	rows, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, rows, 24)
	for _, row := range rows {
		require.Equal(t, []int64{100, 110}, row.Timestamps)
		require.Equal(t, []float64{1, 3}, row.Values)
	}
}

func TestReplicaPartLedTrimChecksOlderConflictingPart(t *testing.T) {
	t.Parallel()
	f := newReplicaColumnarFixtureWithCache(t, true, 0)
	ctx := t.Context()
	f.write(t, 1, []int64{100}, []float64{2}, nil)
	require.NoError(t, f.owner.Flush(ctx))
	_, tagged := f.write(t, 1, []int64{100}, []float64{1}, nil)
	require.NoError(t, f.owner.Flush(ctx))
	e := f.replica
	require.NoError(t, e.LoadPartsReadOnly(ctx))
	require.NoError(t, e.ApplyReplicatedContext(tagged, replicaTrimFixtureFrames(t, 8, true, false)))
	e.mu.Lock()
	e.head.replicaTrim.dirty = false
	ids := e.partLedReplicaTrimIDs(ctx, e.readablePartsLocked())
	e.mu.Unlock()
	require.Len(t, ids, 1)
	require.NoError(t, e.RefreshReplica(ctx))
	require.Equal(t, 16, e.HeadSampleCount(), "the older conflicting value must keep the head winner visible")
}

func TestReplicaPartLedTrimFallsBackAfterConcurrentBackfill(t *testing.T) {
	t.Parallel()
	f, input, tagged, old, oldCtx := newReplicaTrimCandidateFixture(t, 24, 3, false)
	e := f.replica
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, e.ApplyReplicatedContext(tagged, input))
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var blocked atomic.Bool
	f.files.beforeRead = func(key string) {
		if !strings.HasSuffix(key, "/sidx") || !blocked.CompareAndSwap(false, true) {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	result := make(chan []signal.SeriesID, 1)
	go func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.head.replicaTrim.dirty = false
		result <- e.partLedReplicaTrimIDs(ctx, e.readablePartsLocked())
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("candidate scan did not read an SIDX")
	}
	done := make(chan error, 1)
	go func() { done <- e.ApplyReplicatedContext(oldCtx, old) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("candidate scan held the writer gate")
	}
	release()
	require.Nil(t, <-result, "the older time bound was invalidated by backfill")
	require.NoError(t, e.RefreshReplica(ctx))
	require.Equal(t, 45, e.HeadSampleCount())
}

func BenchmarkReplicaTrimPartSelection(b *testing.B) {
	for _, fixture := range []struct {
		name       string
		head, part int
	}{
		{"small-part", 8192, 256},
		{"large-part", 256, 8192},
		{"dense-overlap", 8192, 8192},
	} {
		for _, mode := range []struct {
			name     string
			adaptive bool
		}{{"head-led", false}, {"adaptive", true}} {
			b.Run(fixture.name+"/"+mode.name, func(b *testing.B) {
				benchmarkReplicaTrimPartSelection(b, fixture.head, fixture.part, mode.adaptive)
			})
		}
	}
}

func benchmarkReplicaTrimPartSelection(b *testing.B, headSeries, partSeries int, adaptive bool) {
	b.Helper()
	f, input, tagged, _, _ := newReplicaTrimCandidateFixture(b, headSeries, partSeries, true)
	e, h := f.replica, f.replica.head
	columns := h.buffers.columns
	var indexReads, columnReads, reads, partLed int64
	f.files.beforeRead = func(key string) {
		switch {
		case strings.HasSuffix(key, "/sidx"):
			indexReads++
		case strings.Contains(key, "/c/") && !strings.Contains(key, "/s-"):
			columnReads++
		}
	}
	b.ReportAllocs()
	var indexTotal, columnTotal int64
	for b.Loop() {
		b.StopTimer()
		h.memory.release()
		columns.recycle()
		h.buffers = headBuffers{columns: columns}
		h.sampleRefs = h.sampleRefs[:0]
		h.bytes, h.replicaTrimmedBytes, h.bufferedKnown = 0, 0, false
		require.NoError(b, e.ApplyReplicatedContext(tagged, input))
		f.files.Reset()
		indexReads, columnReads = 0, 0
		b.StartTimer()
		e.mu.Lock()
		parts := e.readablePartsLocked()
		h.replicaTrim.dirty = false
		var candidates []signal.SeriesID
		if adaptive {
			candidates = e.partLedReplicaTrimIDs(tagged, parts)
		}
		if candidates != nil {
			partLed++
		}
		_, complete, err := e.trimReplicaBatchesLocked(tagged, parts, candidates)
		e.mu.Unlock()
		b.StopTimer()
		require.NoError(b, err)
		require.True(b, complete)
		require.Equal(b, headSeries*2-min(headSeries, partSeries), e.HeadSampleCount())
		reads += f.files.Bytes()
		indexTotal += indexReads
		columnTotal += columnReads
		b.StartTimer()
	}
	b.ReportMetric(float64(reads)/float64(b.N), "backend-B/op")
	b.ReportMetric(float64(indexTotal)/float64(b.N), "sidx-reads/op")
	b.ReportMetric(float64(columnTotal)/float64(b.N), "numeric-reads/op")
	b.ReportMetric(float64(partLed)/float64(b.N), "part-led/op")
	b.ReportMetric(float64(min(headSeries, partSeries)), "rows-retired/op")
}
