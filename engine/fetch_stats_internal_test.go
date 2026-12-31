package engine

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

type statsCountingFile struct {
	*file.File

	stats atomic.Int64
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
