package engine

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/vfs/faultfs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/wal"
)

func TestPrivateGenerationsOverlapAndRestoreOnHandoff(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		fs := faultfs.New()
		journal, err := wal.CreateFS(fs, 0)
		require.NoError(t, err)
		t.Cleanup(func() { _ = journal.Close() })

		var term atomic.Uint64
		term.Store(7)
		e := newCanonicalTestEngine(Config{
			Backend: be, Prefix: "private-generations", WAL: journal, WriterID: "test",
			Term: term.Load, DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true,
			PrivateSeriesBackend: true, AsyncPressureFlush: true, PressureGenerations: 2,
			ResidentHeadBytes: 64 << 20, HeadRotationBytes: 1,
		})
		first, second, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		defer unblock()
		e.pressure.beforeBuild = func(epoch uint64) {
			switch epoch {
			case 1:
				close(first)
				<-resume
			case 2:
				close(second)
			}
		}

		write := func(ts int64, value float64) {
			t.Helper()
			var frames bytes.Buffer
			w := wal.NewWriter(&frames)
			for i := range 64 {
				require.NoError(t, seriesRun(benchSeries(i), []int64{ts}, []float64{value})(w))
			}
			_, result, err := e.ApplyPrimary(frames.Bytes(), AppendLimits{})
			require.NoError(t, err)
			require.Equal(t, 64, result.Accepted)
		}

		write(100, 1)
		<-first
		write(200, 2)
		<-second
		e.mu.RLock()
		generations, epoch := len(e.pressureGenerations), e.flushedEpoch
		e.mu.RUnlock()
		require.Equal(t, 2, generations)
		require.Zero(t, epoch, "the newer build cannot checkpoint before the first")
		job := e.startPressureJob()
		term.Store(0)
		unblock()
		<-job.done
		require.ErrorIs(t, job.err, bucketindex.ErrSuperseded)
		require.Empty(t, e.pressureGenerations)
		require.Equal(t, 128, e.HeadSampleCount())
		for _, buf := range replayedHead(t, fs).samples {
			require.Equal(t, []int64{100, 200}, buf.ts)
		}

		term.Store(8)
		require.NoError(t, e.Flush(ctx))
		require.Zero(t, e.HeadSampleCount())
		require.Positive(t, e.flushedEpoch)
		it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 200})
		require.NoError(t, err)
		batches, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.NoError(t, it.Close())
		require.Len(t, batches, 64)
		for _, batch := range batches {
			require.Equal(t, []int64{100, 200}, batch.Timestamps)
			require.Equal(t, []float64{1, 2}, batch.Values)
		}
		require.NoError(t, e.Close(ctx))
	})
}
