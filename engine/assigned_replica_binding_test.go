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

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func assignedReplicaFrames(tb testing.TB, identities []signal.Series, ts int64) []byte {
	tb.Helper()
	var data bytes.Buffer
	writer := wal.NewWriter(&data)
	for i := range identities {
		s := &identities[i]
		id := signal.MetricFingerprint(s.AppendHashInput(nil))
		require.NoError(tb, writer.WriteMetricRegistration(id, *s))
		require.NoError(tb, writer.WriteMetricSamples(id, []int64{ts}, []float64{1}, nil))
	}
	return data.Bytes()
}

func openAssignedReplicaWithHistory(tb testing.TB, identities []signal.Series, cacheBytes int64) (*Engine, *cpuFixtureFile) {
	tb.Helper()
	ctx := tb.Context()
	files, err := backendfile.New(tb.TempDir())
	require.NoError(tb, err)
	reads := &cpuFixtureFile{File: files}
	var term uint64
	cfg := Config{Backend: backend.Cached(reads, cacheBytes), Prefix: "assigned", WriterID: "node", Term: func() uint64 { return term },
		DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true, PrivateSeriesBackend: true}
	owner := New(cfg)
	require.NoError(tb, owner.LoadPartsUnclaimed(ctx))
	term = 1
	for i := range identities {
		ok, err := owner.Append(identities[i], 100, 1)
		require.NoError(tb, err)
		require.True(tb, ok)
	}
	require.NoError(tb, owner.Close(ctx))

	cfg.WriterID = "replica"
	term = 0
	replica := New(cfg)
	require.NoError(tb, replica.LoadPartsUnclaimed(ctx))
	tb.Cleanup(func() { require.NoError(tb, replica.CloseWAL()) })
	return replica, reads
}

func TestAssignedReplicaReusesVerifiedBinding(t *testing.T) {
	t.Parallel()
	s := stagedTestSeries("published")
	replica, reads := openAssignedReplicaWithHistory(t, []signal.Series{s}, 0)
	var sequence replbatch.Sequencer
	firstTerm := replbatch.WithTag(t.Context(), sequence.Next(1))
	data := assignedReplicaFrames(t, []signal.Series{s}, 200)

	reads.Reset()
	require.NoError(t, replica.ApplyReplicatedContext(firstTerm, data))
	require.Positive(t, reads.Bytes(), "the first batch checks the catalog")

	reads.Reset()
	require.NoError(t, replica.ApplyReplicatedContext(firstTerm, data))
	require.Zero(t, reads.Bytes(), "the verified head binding skips catalog reads")

	var conflicting bytes.Buffer
	writer := wal.NewWriter(&conflicting)
	const alias = signal.MetricCollisionBit + 1
	require.NoError(t, writer.WriteMetricRegistration(alias, s))
	require.NoError(t, writer.WriteMetricSamples(alias, []int64{300}, []float64{1}, nil))
	require.ErrorIs(t, replica.ApplyReplicatedContext(firstTerm, conflicting.Bytes()), wal.ErrCorrupt)

	// A catalog can preserve its membership lineage while changing its exact roots.
	replica.mu.LockWriter()
	old := replica.seriesTable
	next := newSeriesSnapshot(old.roots)
	next.lineage = old.lineage
	err := replica.installSeriesSnapshotLocked(next, nil)
	replica.mu.UnlockWriter()
	require.NoError(t, err)
	reads.Reset()
	require.NoError(t, replica.ApplyReplicatedContext(firstTerm, data))
	require.Positive(t, reads.Bytes(), "a catalog replacement requires a fresh proof")

	nextTerm := replbatch.WithTag(t.Context(), sequence.Next(2))
	reads.Reset()
	require.NoError(t, replica.ApplyReplicatedContext(nextTerm, data))
	require.Positive(t, reads.Bytes(), "a new writer term requires a fresh proof")
	reads.Reset()
	require.NoError(t, replica.ApplyReplicatedContext(nextTerm, data))
	require.Zero(t, reads.Bytes())
}

func TestAssignedReplicaCatalogProbeAdmitsNewTerm(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stored, incoming := stagedTestSeries("published"), stagedTestSeries("term-2")
	e, reads := openAssignedReplicaWithHistory(t, []signal.Series{stored}, 0)
	var sequence replbatch.Sequencer
	firstTerm, nextTerm := replbatch.WithTag(ctx, sequence.Next(1)), replbatch.WithTag(ctx, sequence.Next(2))
	firstData := assignedReplicaFrames(t, []signal.Series{stored}, 200)
	nextData := assignedReplicaFrames(t, []signal.Series{incoming}, 201)
	started, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var blocked atomic.Bool
	reads.beforeRead = func(key string) {
		if !strings.HasSuffix(key, "/series-index") || !blocked.CompareAndSwap(false, true) {
			return
		}
		close(started)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}

	firstResult := make(chan error, 1)
	go func() { firstResult <- e.ApplyReplicatedContext(firstTerm, firstData) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("replica did not read the descriptor index")
	}
	nextResult := make(chan error, 1)
	go func() { nextResult <- e.ApplyReplicatedContext(nextTerm, nextData) }()
	select {
	case err := <-nextResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("new writer waited on the first batch's dictionary read")
	}
	release()
	require.ErrorIs(t, <-firstResult, bucketindex.ErrSuperseded)
	require.Equal(t, 1, e.HeadSampleCount())
}

func BenchmarkAssignedReplicaWarmBindings(b *testing.B) {
	const batchSize = 512
	input := nodeExporterInputBatch(batchSize, 0)
	data := assignedReplicaFrames(b, input.series, 200)
	for _, mode := range []struct {
		name       string
		cacheBytes int64
	}{
		{name: "file"},
		{name: "object-cache", cacheBytes: 64 << 20},
	} {
		b.Run(mode.name, func(b *testing.B) {
			replica, reads := openAssignedReplicaWithHistory(b, input.series, mode.cacheBytes)
			var sequence replbatch.Sequencer
			ctx := replbatch.WithTag(b.Context(), sequence.Next(1))
			require.NoError(b, replica.ApplyReplicatedContext(ctx, data))
			reads.Reset()
			b.ReportAllocs()
			for b.Loop() {
				if err := replica.ApplyReplicatedContext(ctx, data); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(reads.Bytes())/float64(b.N), "backend-B/op")
			b.ReportMetric(float64(batchSize*b.N)/b.Elapsed().Seconds(), "samples/s")
		})
	}
}

func recreateAssignedReplicaHead(tb testing.TB, e *Engine) {
	tb.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := e.trimDiskReplicaLocked(tb.Context())
	require.NoError(tb, err)
	e.compactDiskHeadLocked()
	require.Zero(tb, e.head.series.Len())
}

func TestAssignedReplicaReusesCatalogBindingAfterTrim(t *testing.T) {
	t.Parallel()
	s := stagedTestSeries("published")
	e, reads := openAssignedReplicaWithHistory(t, []signal.Series{s}, 0)
	data := assignedReplicaFrames(t, []signal.Series{s}, 100)
	var sequence replbatch.Sequencer
	firstTerm := replbatch.WithTag(t.Context(), sequence.Next(1))

	require.NoError(t, e.ApplyReplicatedContext(firstTerm, data))
	recreateAssignedReplicaHead(t, e)
	reads.Reset()
	require.NoError(t, e.ApplyReplicatedContext(firstTerm, data))
	require.Zero(t, reads.Bytes(), "an exact catalog binding survives head recreation")

	recreateAssignedReplicaHead(t, e)
	e.mu.LockWriter()
	old := e.seriesTable
	next := newSeriesSnapshot(old.roots)
	next.lineage = old.lineage
	err := e.installSeriesSnapshotLocked(next, nil)
	e.mu.UnlockWriter()
	require.NoError(t, err)
	reads.Reset()
	require.NoError(t, e.ApplyReplicatedContext(firstTerm, data))
	require.Positive(t, reads.Bytes(), "a catalog version change rechecks the binding")

	recreateAssignedReplicaHead(t, e)
	nextTerm := replbatch.WithTag(t.Context(), sequence.Next(2))
	reads.Reset()
	require.NoError(t, e.ApplyReplicatedContext(nextTerm, data))
	require.Positive(t, reads.Bytes(), "a term change rechecks the binding")

	recreateAssignedReplicaHead(t, e)
	e.mu.LockWriter()
	const conflictingAlias = signal.MetricCollisionBit + 1
	e.head.register(series.Entry{ID: assignedKey(conflictingAlias), Series: s})
	e.noteAssignedAlias(signal.MetricFingerprint(s.AppendHashInput(nil)), conflictingAlias)
	e.mu.UnlockWriter()
	require.ErrorIs(t, e.ApplyReplicatedContext(nextTerm, data), wal.ErrCorrupt,
		"a catalog proof cannot override a conflicting live binding")
}

func BenchmarkAssignedReplicaBindingsAfterTrim(b *testing.B) {
	const batchSize = 512
	input := nodeExporterInputBatch(batchSize, 0)
	data := assignedReplicaFrames(b, input.series, 100)
	for _, mode := range []struct {
		name       string
		cacheBytes int64
	}{
		{name: "file"},
		{name: "object-cache", cacheBytes: 64 << 20},
	} {
		b.Run(mode.name, func(b *testing.B) {
			e, reads := openAssignedReplicaWithHistory(b, input.series, mode.cacheBytes)
			var sequence replbatch.Sequencer
			ctx := replbatch.WithTag(b.Context(), sequence.Next(1))
			require.NoError(b, e.ApplyReplicatedContext(ctx, data))
			recreateAssignedReplicaHead(b, e)
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			var readBytes int64
			for b.Loop() {
				reads.Reset()
				if err := e.ApplyReplicatedContext(ctx, data); err != nil {
					b.Fatal(err)
				}
				readBytes += reads.Bytes()
				b.StopTimer()
				recreateAssignedReplicaHead(b, e)
				b.StartTimer()
			}
			b.ReportMetric(float64(readBytes)/float64(b.N), "backend-B/op")
			b.ReportMetric(float64(batchSize*b.N)/b.Elapsed().Seconds(), "samples/s")
			if e.replicaBindings != nil {
				b.ReportMetric(float64(e.replicaBindings.Stats().Bytes), "binding-B")
			}
		})
	}
}
