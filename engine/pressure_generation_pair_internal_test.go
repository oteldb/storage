package engine

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/vfs/faultfs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type pairPublicationFailure struct{ *file.File }

func (b pairPublicationFailure) CompareAndSwap(ctx context.Context, key string, expected backend.Version, data []byte) (backend.Version, bool, error) {
	ix, err := bucketindex.Decode(data)
	if err == nil && len(ix.Entries) != 0 {
		return backend.VersionAbsent, false, context.DeadlineExceeded
	}
	return b.File.CompareAndSwap(ctx, key, expected, data)
}

func TestFrozenGenerationPairPublishesAndRecovers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		second      int64
		newID       bool
		fenced      bool
		publishFail bool
		parts       int
	}{
		{name: "shared-series", second: 200, parts: 1},
		{name: "overlap", second: 100, parts: 2},
		{name: "new-series", second: 200, newID: true, parts: 2},
		{name: "tenure-changed", second: 200, fenced: true},
		{name: "catalog-failed", second: 200, publishFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			fs := faultfs.New()
			journal, err := wal.CreateFS(fs, 0)
			require.NoError(t, err)
			var term atomic.Uint64
			term.Store(3)
			cfg := Config{Backend: be, Prefix: "pair", WAL: journal, WriterID: "pair-owner", Term: term.Load,
				DiskSeries: true, SeparateSeries: true, PrivateSeriesBackend: true, MetricSeriesChunks: true,
				AsyncPressureFlush: true, PressureGenerations: 2, ResidentHeadBytes: 64 << 20,
			}
			if tc.publishFail {
				cfg.Backend = pairPublicationFailure{be}
			}
			e := newCanonicalTestEngine(cfg)
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
			for generation, ts := range []int64{100, tc.second} {
				for i := range 64 {
					id := i
					if tc.newID && generation == 1 && i == 63 {
						id++
					}
					s := benchSeries(id)
					result, err := e.AppendBatch([]signal.SeriesID{s.Hash()}, []int64{ts},
						[]float64{float64(generation + 1)}, []float64{float64(generation + 2)},
						func(int) signal.Series { return s }, AppendLimits{})
					require.NoError(t, err)
					require.Equal(t, 1, result.Accepted)
				}
				e.mu.Lock()
				err := e.freezePressureGenerationLocked(ctx)
				e.mu.Unlock()
				require.NoError(t, err)
			}
			assertVisible := func() {
				t.Helper()
				it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 200})
				require.NoError(t, err)
				batches, err := fetch.Drain(ctx, it)
				require.NoError(t, err)
				if tc.newID {
					require.Len(t, batches, 65)
				} else {
					require.Len(t, batches, 64)
				}
				if tc.second != 100 && !tc.newID {
					for _, batch := range batches {
						require.Equal(t, []int64{100, 200}, batch.Timestamps)
						require.Equal(t, []float64{1, 2}, batch.Values)
						require.Equal(t, []float64{2, 3}, batch.ScaleFactors)
					}
				}
			}
			assertVisible()
			if tc.fenced {
				e.pressure.beforeBuild = func(uint64) { term.Store(0) }
				require.ErrorIs(t, e.Flush(ctx), bucketindex.ErrSuperseded)
				require.Equal(t, 128, e.HeadSampleCount())
				require.Len(t, replayedHead(t, fs).samples, 64)
				require.Empty(t, e.pressureGenerations)
				assertVisible()
				return
			}
			if tc.publishFail {
				require.ErrorIs(t, e.Flush(ctx), context.DeadlineExceeded)
				require.Equal(t, 1, e.PartCount())
				ix, err := bucketindex.Load(ctx, be, e.indexKey())
				require.NoError(t, err)
				require.Empty(t, ix.Entries)
				require.Zero(t, ix.WriterEpoch(cfg.WriterID))
				for _, buf := range replayedHead(t, fs).samples {
					require.Equal(t, []int64{100, 200}, buf.ts)
				}
				assertVisible()
				return
			}
			require.NoError(t, e.Flush(ctx))
			require.Equal(t, tc.parts, e.PartCount())
			require.EqualValues(t, 2, e.flushedEpoch)
			require.Zero(t, e.HeadSampleCount())
			require.NoError(t, e.LoadParts(ctx))
			assertVisible()
		})
	}
}
