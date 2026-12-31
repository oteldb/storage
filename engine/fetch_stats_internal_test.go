package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

type statsCountingFile struct {
	*file.File

	stats atomic.Int64
}

func TestPagedStatsSelectiveRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	counter := backendtest.NewSizedByteCounter(files)
	e := newCanonicalTestEngine(Config{Backend: counter, Prefix: "stats-pages", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, AggregateStats: true})
	t.Cleanup(func() { require.NoError(t, e.Close(context.WithoutCancel(ctx))) })
	const n = 2*statsPageRows + 1
	for i := range n {
		for j := range i%3 + 1 {
			_, err := e.Append(benchSeries(i), int64(j+1), float64(i+j))
			require.NoError(t, err)
		}
	}
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	pt := e.parts[0]
	key := statsKey(pt.prefix)
	raw, err := files.Read(ctx, key)
	require.NoError(t, err)
	require.Equal(t, statsPageMagic, binary.BigEndian.Uint32(raw))
	require.Len(t, raw, int(statsPageSize(n)))
	want, err := pt.decodePartStats(ctx, raw)
	require.NoError(t, err)
	ids, err := pt.index.idSource(ctx)
	require.NoError(t, err)
	selected := []signal.SeriesID{ids.At(0), ids.At(1), ids.At(n - 1)}
	counter.Reset()
	got, err := pt.sharedStatsFor(ctx, selected)
	require.NoError(t, err)
	require.Len(t, got, len(selected))
	for _, id := range selected {
		require.Equal(t, want[id], got[id])
	}
	require.EqualValues(t, 4+statsPageBytes+statsRowBytes+3*4+sidecar.OrdinalFooterBytes, counter.Bytes())

	counter.Reset()
	agg, err := e.AggregateRange(ctx, fetch.Request{Start: 0, End: 10})
	require.NoError(t, err)
	require.Equal(t, want, agg)
	require.NotContains(t, counter.Report(), watermark.Key(pt.prefix))

	for _, tc := range []struct {
		name   string
		offset int
		usable bool
	}{
		{"unselected page", 4 + statsPageBytes, true},
		{"selected page", 4, false},
		{"directory", 4 + n*statsRowBytes, false},
		{"binding", len(raw) - sidecar.OrdinalFooterBytes, false},
		{"footer", len(raw) - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			corrupt := bytes.Clone(raw)
			corrupt[tc.offset] ^= 1
			got, err := pt.selectedPagedStats(t.Context(), selected, corrupt)
			if tc.usable {
				require.NoError(t, err)
				require.Equal(t, want[selected[0]], got[selected[0]])
			} else {
				require.ErrorIs(t, err, errStatsCorrupt)
			}
			_, err = pt.decodePartStats(t.Context(), corrupt)
			require.ErrorIs(t, err, errStatsCorrupt)
		})
	}
	corrupt := bytes.Clone(raw)
	corrupt[4] ^= 1
	require.NoError(t, files.Write(ctx, key, corrupt))
	agg, err = e.AggregateRange(ctx, fetch.Request{Start: 0, End: 10})
	require.NoError(t, err)
	require.Equal(t, want, agg)
}

func FuzzPagedStats(f *testing.F) {
	ctx := f.Context()
	files, err := file.New(f.TempDir())
	require.NoError(f, err)
	e := newCanonicalTestEngine(Config{Backend: files, Prefix: "stats-fuzz", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, AggregateStats: true})
	f.Cleanup(func() { require.NoError(f, e.Close(context.WithoutCancel(ctx))) })
	for i := range statsPageRows + 1 {
		_, err := e.Append(benchSeries(i), 1, float64(i))
		require.NoError(f, err)
	}
	require.NoError(f, e.Flush(ctx))
	pt := e.parts[0]
	raw, err := files.Read(ctx, statsKey(pt.prefix))
	require.NoError(f, err)
	f.Add(raw)
	f.Add(raw[:len(raw)-1])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := pt.decodePartStats(t.Context(), data)
		if err == nil && bytes.Equal(data, raw) {
			require.Len(t, got, statsPageRows+1)
		}
		if len(data) >= 4 && binary.BigEndian.Uint32(data) == statsPageMagic {
			selected, err := pt.selectedPagedStats(t.Context(), []signal.SeriesID{benchSeries(0).Hash()}, data)
			if err == nil && bytes.Equal(data, raw) {
				require.Equal(t, got[benchSeries(0).Hash()], selected[benchSeries(0).Hash()])
			}
		}
	})
}

func TestAggregateReadsOnlyUsableStats(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := &statsCountingFile{File: f}
	e := newCanonicalTestEngine(Config{Backend: be, Prefix: "stats-grid", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, AggregateStats: true, DecodeCacheBytes: 1 << 20})
	t.Cleanup(func() { require.NoError(t, e.Close(context.WithoutCancel(ctx))) })
	for _, ts := range []int64{100, 105, 110} {
		_, err := e.Append(benchSeries(0), ts, float64(ts))
		require.NoError(t, err)
	}
	require.NoError(t, e.Flush(ctx))
	r := fetch.Request{Start: 90, End: 120}
	for _, tc := range []struct {
		name  string
		spec  WindowSpec
		reads int64
	}{
		{"straddles fine buckets", WindowSpec{Step: 5, Window: 15}, 0},
		{"misaligned window", WindowSpec{Step: 30, Window: 35}, 0},
		{"one left-open bucket", WindowSpec{Step: 30, Window: 30}, 1},
		{"anchor splits the part", WindowSpec{Step: 30, Window: 30, Anchor: 105}, 0},
	} {
		be.stats.Store(0)
		got, err := e.AggregateWindow(ctx, r, tc.spec)
		require.NoError(t, err, tc.name)
		require.NotEmpty(t, got, tc.name)
		require.Equal(t, tc.reads, be.stats.Load(), tc.name)
	}
	be.stats.Store(0)
	partial, err := e.AggregateRange(ctx, fetch.Request{Start: 105, End: 120})
	require.NoError(t, err)
	require.InDelta(t, 215, partial[benchSeries(0).Hash()].Sum, 0)
	require.Zero(t, be.stats.Load())
	_, err = e.Append(benchSeries(0), 110, 200)
	require.NoError(t, err)
	overlap, err := e.AggregateRange(ctx, r)
	require.NoError(t, err)
	require.InDelta(t, 405, overlap[benchSeries(0).Hash()].Sum, 0)
	require.Zero(t, be.stats.Load())
}

func TestAggregateFallbackReadsSelectedBlocks(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cache int64
	}{{"uncached", 0}, {"cached", 1 << 20}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f, err := file.New(t.TempDir())
			require.NoError(t, err)
			be := backendtest.NewSizedByteCounter(f)
			e := newCanonicalTestEngine(Config{Backend: be, Prefix: "agg-fallback", DiskSeries: true,
				SeparateSeries: true, MetricSeriesChunks: true, MetricBlockRows: 4, DecodeCacheBytes: tc.cache})
			t.Cleanup(func() { require.NoError(t, e.Close(context.WithoutCancel(ctx))) })
			for i := range 64 {
				for j := range 12 {
					_, err := e.Append(benchSeries(i), int64(100+j), float64(i+j))
					require.NoError(t, err)
				}
			}
			require.NoError(t, e.Flush(ctx))
			r := fetch.Request{Start: 0, End: 120, Matchers: []fetch.Matcher{{
				Name: []byte("instance"), Match: func(v signal.Value) bool {
					return v.Equal(signal.StringValue([]byte("0"))) || v.Equal(signal.StringValue([]byte("1")))
				},
			}}}
			be.Reset()
			got, err := e.AggregateRange(ctx, r)
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.InDelta(t, 66, got[benchSeries(0).Hash()].Sum, 0)
			require.InDelta(t, 78, got[benchSeries(1).Hash()].Sum, 0)
			if tc.cache != 0 {
				require.Less(t, e.blockCache.stats().Items, 64, "only the selected runs should be cached")
			}
			steps, err := e.AggregateStep(ctx, r, 4)
			require.NoError(t, err)
			require.Len(t, steps[benchSeries(0).Hash()], 3)
			require.InDelta(t, 6, steps[benchSeries(0).Hash()][0].Sum, 0)
		})
	}
}

func (b *statsCountingFile) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "/stats") {
		b.stats.Add(1)
	}
	return b.File.Read(ctx, key)
}

func (b *statsCountingFile) ReadAt(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if off == 0 && strings.HasSuffix(key, "/stats") {
		b.stats.Add(1)
	}
	return b.File.ReadAt(ctx, key, off, n)
}

func TestFetchSkipsSharedAggregateStats(t *testing.T) {
	t.Parallel()
	f, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := &statsCountingFile{File: f}
	e := newCanonicalTestEngine(Config{Backend: be, Prefix: "fetch-stats", DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true, AggregateStats: true})
	t.Cleanup(func() { require.NoError(t, e.Close(t.Context())) })
	identity := benchSeries(0)
	for i := range 3 {
		_, err := e.Append(identity, int64(100+i), float64(i+1))
		require.NoError(t, err)
		_, err = e.Append(benchSeries(1), int64(100+i), 100)
		require.NoError(t, err)
		require.NoError(t, e.Flush(t.Context()))
	}
	be.stats.Store(0)
	r := fetch.Request{Start: 0, End: 1000}
	it, err := e.Fetch(t.Context(), r)
	require.NoError(t, err)
	batches, err := fetch.Drain(t.Context(), it)
	require.NoError(t, err)
	require.NoError(t, it.Close())
	require.Len(t, batches, 2)
	for _, batch := range batches {
		require.Equal(t, []int64{100, 101, 102}, batch.Timestamps)
		if batch.ID == identity.Hash() {
			require.Equal(t, []float64{1, 2, 3}, batch.Values)
			require.True(t, batch.Series.Equal(identity))
		} else {
			require.Equal(t, []float64{100, 100, 100}, batch.Values)
		}
	}
	require.Zero(t, be.stats.Load(), "sample fetch must not read aggregate sidecars")
	plan, _, err := e.planAggregate(t.Context(), r, &stepGrid{})
	require.NoError(t, err)
	defer plan.releaseParts()
	require.Len(t, plan.ids, 2)
	require.Positive(t, be.stats.Load(), "aggregate planning must retain optional statistics")
	for _, p := range plan.liveParts {
		stats, ok := plan.seriesStat(t.Context(), p, identity.Hash())
		require.True(t, ok)
		require.InDelta(t, 1, stats.Count, 0)
	}
}
