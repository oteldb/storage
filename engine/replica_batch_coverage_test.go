//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/obs/obstest"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/wal"
)

type replicaCoverageFixture struct {
	owner, replica *Engine
	files          *cpuFixtureFile
}

func newReplicaCoverageFixture(tb testing.TB, enable bool, maxPartBytes int64) replicaCoverageFixture {
	tb.Helper()
	ctx := tb.Context()
	root := tb.TempDir()
	files, err := file.New(filepath.Join(root, "store"))
	require.NoError(tb, err)
	measured := &cpuFixtureFile{File: files}
	writer, err := wal.Create(filepath.Join(root, "wal"), 0)
	require.NoError(tb, err)
	cfg := Config{
		Backend: measured, Prefix: "coverage", WriterID: "owner", Term: func() uint64 { return 1 }, WAL: writer,
		DiskSeries: true, SeparateSeries: true, PrivateSeriesBackend: true, MetricSeriesChunks: true,
		AsyncPressureFlush: true, PressureGenerations: 2, ReplicaBatchCoverage: enable,
		ResidentHeadBytes: 64 << 20, MaxPartBytes: maxPartBytes,
	}
	owner := New(cfg)
	tb.Cleanup(func() { require.NoError(tb, owner.CloseWAL()) })
	require.NoError(tb, owner.LoadPartsUnclaimed(ctx))
	cfg.WAL, cfg.WriterID, cfg.Term = nil, "replica", func() uint64 { return 0 }
	replica := New(cfg)
	tb.Cleanup(func() { require.NoError(tb, replica.CloseWAL()) })
	require.NoError(tb, replica.LoadPartsUnclaimed(ctx))
	return replicaCoverageFixture{owner: owner, replica: replica, files: measured}
}

func (f replicaCoverageFixture) accept(tb testing.TB, start, count int, timestamp int64) ([]byte, replbatch.Tag) {
	tb.Helper()
	var data bytes.Buffer
	writer := wal.NewWriter(&data)
	for n := range count {
		s := benchSeries(start + n)
		id := s.Hash()
		require.NoError(tb, writer.WriteSeries(id, s))
		require.NoError(tb, writer.WriteSamplesSF(id, []int64{timestamp + int64(n)}, []float64{float64(n + 1)}, []float64{2}))
	}
	accepted, stats, tag, err := f.owner.ApplyPrimaryTagged(tb.Context(), data.Bytes(), AppendLimits{})
	require.NoError(tb, err)
	require.Equal(tb, count, stats.Accepted)
	return accepted, tag
}

func (f replicaCoverageFixture) replicate(tb testing.TB, start, count int, timestamp int64) replbatch.Tag {
	tb.Helper()
	data, tag := f.accept(tb, start, count, timestamp)
	require.NoError(tb, f.replica.ApplyReplicatedContext(replbatch.WithTag(tb.Context(), tag), data))
	return tag
}

func (f replicaCoverageFixture) adopt(ctx context.Context) error {
	f.replica.mu.Lock()
	defer f.replica.mu.Unlock()
	return f.replica.loadPartsLocked(ctx, loadReplicaRefresh)
}

func (f replicaCoverageFixture) enableReplicaOrdinals(tb testing.TB) {
	tb.Helper()
	w, err := wal.Create(tb.TempDir(), 0)
	require.NoError(tb, err)
	f.replica.cfg.WAL, f.replica.cfg.HeadRotationBytes = w, 4<<20
	f.replica.enableRetainedRegistry()
	require.Nil(tb, f.replica.head.samples)
}

func TestReplicaBatchCoverageKeepsUnflushedTail(t *testing.T) {
	t.Parallel()
	for _, ordinal := range []bool{false, true} {
		name := "map"
		if ordinal {
			name = "ordinal"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testReplicaBatchCoverageKeepsUnflushedTail(t, ordinal)
		})
	}
}

func testReplicaBatchCoverageKeepsUnflushedTail(t *testing.T, ordinal bool) {
	t.Helper()
	f := newReplicaCoverageFixture(t, true, 128)
	ctx := t.Context()
	if ordinal {
		f.enableReplicaOrdinals(t)
	}
	observed, metrics := obstest.New(t)
	f.replica.cfg.Obs = observed
	first := f.replicate(t, 0, 12, 100)
	require.NoError(t, f.owner.Flush(ctx))
	second := f.replicate(t, 12, 3, 800)
	require.Len(t, f.replica.head.replicaSlabs.batches, 2)
	require.NoError(t, f.adopt(ctx))
	require.Greater(t, len(f.replica.parts), 1)

	var sampleReads atomic.Int64
	f.files.beforeRead = func(key string) {
		if strings.Contains(key, "/c/") && !strings.Contains(key, "/s-") {
			sampleReads.Add(1)
		}
	}
	f.replica.mu.Lock()
	f.replica.retireReplicaBatchSlabsLocked(ctx, f.replica.readablePartsLocked())
	f.replica.mu.Unlock()
	require.Zero(t, sampleReads.Load())
	require.EqualValues(t, 12, metrics.Counter("storage.flush.replica_covered_rows"))
	require.NotContains(t, f.replica.head.replicaSlabs.batches, first)
	require.Contains(t, f.replica.head.replicaSlabs.batches, second)
	require.Equal(t, 3, f.replica.HeadSampleCount())

	it, err := f.replica.Fetch(ctx, fetch.Request{Start: 0, End: 1000})
	require.NoError(t, err)
	rows, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, rows, 15)
	for _, row := range rows {
		require.Equal(t, []float64{2}, row.ScaleFactors)
	}
}

func TestReplicaBatchCoverageKeepsUnprovedSlab(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"unpublished", "missing output", "changed buffer", "competing output"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			f := newReplicaCoverageFixture(t, true, 128)
			ctx := t.Context()
			first := f.replicate(t, 0, 12, 100)
			if mode != "unpublished" {
				require.NoError(t, f.owner.Flush(ctx))
				if mode == "competing output" {
					f.accept(t, 1, 1, 101)
					require.NoError(t, f.owner.Flush(ctx))
				}
				require.NoError(t, f.adopt(ctx))
			}
			switch mode {
			case "missing output":
				require.Greater(t, len(f.replica.parts), 1)
				p := f.replica.parts[len(f.replica.parts)-1]
				require.NoError(t, f.files.Delete(ctx, sidxKey(p.prefix)))
			case "changed buffer":
				f.replicate(t, 1, 1, 101)
			}
			before := f.replica.HeadSampleCount()
			f.replica.mu.Lock()
			f.replica.retireReplicaBatchSlabsLocked(ctx, f.replica.readablePartsLocked())
			f.replica.mu.Unlock()
			require.Equal(t, before, f.replica.HeadSampleCount())
			require.Contains(t, f.replica.head.replicaSlabs.batches, first)
		})
	}
}

type failingReplicaCoverageCommit struct{ *cpuFixtureFile }

func (*failingReplicaCoverageCommit) CompareAndSwap(context.Context, string, backend.Version, []byte) (backend.Version, bool, error) {
	return backend.VersionAbsent, false, context.DeadlineExceeded
}

func TestReplicaBatchCoverageRequiresCommittedOutputs(t *testing.T) {
	t.Parallel()
	f := newReplicaCoverageFixture(t, true, 0)
	ctx := t.Context()
	tag := f.replicate(t, 0, 12, 100)
	f.owner.cfg.Backend = &failingReplicaCoverageCommit{f.files}
	require.ErrorIs(t, f.owner.Flush(ctx), context.DeadlineExceeded)
	keys, err := f.files.List(ctx, f.owner.cfg.Prefix)
	require.NoError(t, err)
	var proofs int
	for _, key := range keys {
		if strings.HasSuffix(key, "/"+replbatch.CoverageObject) {
			proofs++
		}
	}
	require.Equal(t, 1, proofs, "the proof exists although its catalog CAS failed")

	require.NoError(t, f.replica.RefreshReplica(ctx))
	require.Contains(t, f.replica.head.replicaSlabs.batches, tag)
	require.Equal(t, 12, f.replica.HeadSampleCount())
}

func BenchmarkReplicaBatchRetirement(b *testing.B) {
	for _, mode := range []struct {
		name    string
		enabled bool
	}{{"exact", false}, {"slab", true}} {
		b.Run(mode.name, func(b *testing.B) {
			f := newReplicaCoverageFixture(b, mode.enabled, 0)
			f.enableReplicaOrdinals(b)
			ctx := b.Context()
			data, tag := f.accept(b, 0, 4096, 100)
			require.NoError(b, f.owner.Flush(ctx))
			f.replicate(b, 4096, 512, 10_000)
			require.NoError(b, f.adopt(ctx))
			tagged := replbatch.WithTag(ctx, tag)
			for b.Loop() {
				b.StopTimer()
				require.NoError(b, f.replica.ApplyReplicatedContext(tagged, data))
				b.StartTimer()
				f.replica.mu.Lock()
				rebuild, err := f.replica.trimDiskReplicaLocked(ctx)
				f.replica.mu.Unlock()
				if err != nil || rebuild {
					b.Fatalf("trim: rebuild=%v, err=%v", rebuild, err)
				}
				b.StopTimer()
				require.Equal(b, 512, f.replica.HeadSampleCount())
				b.StartTimer()
			}
		})
	}
}
