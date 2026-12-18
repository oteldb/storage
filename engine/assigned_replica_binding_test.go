//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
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
