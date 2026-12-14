package engine

import (
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/faultbackend"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type replicaTestSample struct {
	ts        int64
	value, sf float64
}

func replicaSamplePayload(t *testing.T, s signal.Series, points ...replicaTestSample) []byte {
	t.Helper()
	return primaryPayload(t, func(w *wal.Writer) error {
		if err := w.WriteSeries(s.Hash(), s); err != nil {
			return err
		}
		ts, values, sf := make([]int64, len(points)), make([]float64, len(points)), make([]float64, len(points))
		for i, p := range points {
			ts[i], values[i], sf[i] = p.ts, p.value, p.sf
		}
		return w.WriteSamplesSF(s.Hash(), ts, values, sf)
	})
}

func TestDiskReplicaRefreshPreservesLaterAcceptedSamples(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		durable, late replicaTestSample
	}{
		{"OOO", replicaTestSample{100, 1, 1}, replicaTestSample{95, 2, 1}},
		{"same timestamp update", replicaTestSample{100, 1, 1}, replicaTestSample{100, 2, 1}},
		{"signed zero", replicaTestSample{100, 0, 1}, replicaTestSample{100, math.Copysign(0, -1), 1}},
		{"NaN payload", replicaTestSample{100, math.Float64frombits(0x7ff8000000000001), 1}, replicaTestSample{100, math.Float64frombits(0x7ff8000000000002), 1}},
		{"scale factor", replicaTestSample{100, 1, 2}, replicaTestSample{100, 1, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			be := backend.Memory()
			owner := New(Config{Backend: be, Prefix: "safe-trim", DiskSeries: true, WriterID: "primary", Term: func() uint64 { return 7 }, OOOWindow: 10})
			s := benchSeries(1)
			_, result, err := owner.ApplyPrimary(replicaSamplePayload(t, s, tc.durable), AppendLimits{})
			require.NoError(t, err)
			require.Equal(t, 1, result.Accepted)
			require.NoError(t, owner.Flush(t.Context()))
			accepted, result, err := owner.ApplyPrimary(replicaSamplePayload(t, s, tc.late), AppendLimits{})
			require.NoError(t, err)
			require.Equal(t, 1, result.Accepted)
			var term atomic.Uint64
			replica := New(Config{Backend: be, Prefix: "safe-trim", DiskSeries: true, WriterID: "replica", Term: term.Load, OOOWindow: 10})
			require.NoError(t, replica.LoadPartsUnclaimed(t.Context()))
			require.NoError(t, replica.ApplyReplicated(accepted))
			replica.cfg.ResidentHeadBytes = 1
			require.ErrorIs(t, replica.ApplyReplicated(replicaSamplePayload(t, benchSeries(2), replicaTestSample{101, 3, 1})), ErrReplicaHeadFull)
			require.False(t, replica.Stats().IndexFenced)
			buf := replica.head.samples[s.Hash()]
			require.NotNil(t, buf)
			require.Equal(t, []int64{tc.late.ts}, buf.ts)
			require.Equal(t, math.Float64bits(tc.late.value), math.Float64bits(buf.values[0]))
			require.Equal(t, math.Float64bits(tc.late.sf), math.Float64bits(bufSF(buf, 0)))
			// Promotion must persist the accepted tail that the previous primary never flushed.
			term.Store(8)
			require.NoError(t, replica.Flush(t.Context()))
			reopened := New(Config{Backend: be, Prefix: "safe-trim", DiskSeries: true, WriterID: "replica"})
			require.NoError(t, reopened.LoadParts(t.Context()))
			it, err := reopened.Fetch(t.Context(), fetch.Request{Start: tc.late.ts, End: tc.late.ts})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, it.Close()) })
			batches, err := fetch.Drain(t.Context(), it)
			require.NoError(t, err)
			require.Len(t, batches, 1)
			require.Len(t, batches[0].Values, 1)
			require.Equal(t, math.Float64bits(tc.late.value), math.Float64bits(batches[0].Values[0]))
			weight := 1.0
			if batches[0].ScaleFactors != nil {
				weight = batches[0].ScaleFactors[0]
			}
			require.Equal(t, math.Float64bits(tc.late.sf), math.Float64bits(weight))
		})
	}
}

func TestDiskReplicaRefreshRequiresUnambiguousPersistedSamples(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		parts [][]replicaTestSample
		head  []replicaTestSample
		want  int
	}{
		{"exact", [][]replicaTestSample{{{100, 1, 1}}}, []replicaTestSample{{100, 1, 1}}, 0},
		{"head conflict", [][]replicaTestSample{{{100, 1, 1}}}, []replicaTestSample{{100, 2, 1}, {100, 1, 1}}, 2},
		{"part conflict", [][]replicaTestSample{{{100, 1, 1}}, {{100, 2, 1}}}, []replicaTestSample{{100, 1, 1}}, 1},
		{"weighted tail", [][]replicaTestSample{{{100, 1, 3}}}, []replicaTestSample{{100, 1, 3}, {95, 2, 4}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			be := backend.Memory()
			owner := New(Config{Backend: be, Prefix: "exact-trim", DiskSeries: true})
			s := benchSeries(1)
			for _, points := range tc.parts {
				require.NoError(t, owner.ApplyReplicated(replicaSamplePayload(t, s, points...)))
				require.NoError(t, owner.Flush(t.Context()))
			}
			replica := New(Config{Backend: be, Prefix: "exact-trim", DiskSeries: true})
			require.NoError(t, replica.ApplyReplicated(replicaSamplePayload(t, s, tc.head...)))
			require.NoError(t, replica.RefreshReplica(t.Context()))
			require.Equal(t, tc.want, replica.HeadSampleCount())
			if tc.name == "weighted tail" {
				buf := replica.head.samples[s.Hash()]
				require.Equal(t, []int64{95}, buf.ts)
				require.Equal(t, []float64{4}, buf.weights(), "retaining an OOO tail preserves its aligned weight")
			}
		})
	}
}

func TestTrimProvenReplicaSamplesOrder(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		ts          []int64
		wantTS      []int64
		wantValues  []float64
		wantWeights []float64
	}{
		{
			"ordered",
			[]int64{0, 1, 1, 2, 3, 5},
			[]int64{0, 2, 3, 5},
			[]float64{10, 40, 50, 60},
			[]float64{1, 4, 5, 6},
		},
		{
			"out of order",
			[]int64{3, 1, 5, 1, 2, 0},
			[]int64{3, 5, 2, 0},
			[]float64{10, 30, 50, 60},
			[]float64{1, 3, 5, 6},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			buf := sampleBuf{ts: tt.ts, values: []float64{10, 20, 30, 40, 50, 60}, sf: new([]float64{1, 2, 3, 4, 5, 6})}
			proofs := []replicaSampleProof{
				{timestamp: 1, seen: true},
				{timestamp: 2, seen: true, ambiguous: true},
				{timestamp: 3},
				{timestamp: 4, seen: true},
			}
			trimProvenReplicaSamples(&buf, proofs)
			require.Equal(t, tt.wantTS, buf.ts)
			require.Equal(t, tt.wantValues, buf.values)
			require.Equal(t, tt.wantWeights, buf.weights())
		})
	}
}

func TestDiskReplicaRetainsUnsupportedCoverageProofs(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"rolled part", "oversized series"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			be := backend.Memory()
			s := benchSeries(1)
			owner := New(Config{Backend: be, Prefix: "unsupported-trim", DiskSeries: true, WriterID: "primary"})
			ok, err := owner.Append(s, 100, 1)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, owner.Flush(t.Context()))
			points := []replicaTestSample{{100, 1, 1}}
			if mode == "rolled part" {
				require.NoError(t, owner.MergeWith(t.Context(), MergeOptions{Force: true, Downsample: []DownsampleTier{{Before: 1000, Interval: 10, Agg: signal.AggLast}}}))
			} else {
				points = make([]replicaTestSample, maxReplicaTrimSamples+1)
				for i := range points {
					points[i] = replicaTestSample{100, 1, 1}
				}
			}
			replica := New(Config{Backend: be, Prefix: "unsupported-trim", DiskSeries: true, WriterID: "replica", Term: func() uint64 { return 0 }})
			require.NoError(t, replica.LoadPartsUnclaimed(t.Context()))
			require.NoError(t, replica.ApplyReplicated(replicaSamplePayload(t, s, points...)))
			replica.cfg.ResidentHeadBytes = 1
			require.ErrorIs(t, replica.ApplyReplicated(replicaSamplePayload(t, s, replicaTestSample{101, 2, 1})), ErrReplicaHeadFull)
			require.Equal(t, len(points), replica.HeadSampleCount())
		})
	}
}

func TestDiskReplicaProofFailureKeepsAccountingCurrent(t *testing.T) {
	t.Parallel()
	be := faultbackend.Wrap(backend.Memory())
	owner := New(Config{Backend: be, Prefix: "proof-failure", DiskSeries: true})
	a, b := benchSeries(1), benchSeries(2)
	for i, s := range []signal.Series{a, b} {
		ok, err := owner.Append(s, int64(100+i), float64(1+i))
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = owner.Append(s, int64(200+i), float64(2+i))
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, owner.Flush(t.Context()))
	}
	replica := New(Config{Backend: be, Prefix: "proof-failure", DiskSeries: true})
	require.NoError(t, replica.LoadPartsUnclaimed(t.Context()))
	require.NoError(t, replica.ApplyReplicated(replicaSamplePayload(t, a, replicaTestSample{100, 1, 1})))
	require.NoError(t, replica.ApplyReplicated(replicaSamplePayload(t, b, replicaTestSample{101, 2, 1})))
	// Fail the part containing the second identity in proof order.
	second := owner.parts[1].prefix
	if b.Hash().Compare(a.Hash()) < 0 {
		second = owner.parts[0].prefix
	}
	be.Add(faultbackend.Rule{Kind: faultbackend.Read, Err: errInjectedWAL, Match: func(op faultbackend.Op) bool {
		return strings.HasPrefix(op.Key, second+"/c/")
	}})
	require.ErrorIs(t, replica.RefreshReplica(t.Context()), errInjectedWAL)
	require.Equal(t, 1, replica.HeadSampleCount())
	require.EqualValues(t, 1, replica.Stats().HeadSamples)
	require.EqualValues(t, SampleBytes, replica.HeadBytes(), "a later proof error cannot leave stale accounting for safely trimmed samples")
	headers, numerics, rows := replicaArenaPages(replica.head.memory)
	require.Equal(t, 1, headers)
	require.Equal(t, 1, numerics)
	require.Equal(t, 1, rows, "proof errors reclaim the first identity's drained arena ownership")
}

func TestDiskReplicaProofAllowsConcurrentAppend(t *testing.T) {
	t.Parallel()

	t.Run("unchanged term", func(t *testing.T) {
		t.Parallel()
		testDiskReplicaProofAllowsConcurrentAppend(t, false)
	})
	t.Run("term changes before publish", func(t *testing.T) {
		t.Parallel()
		testDiskReplicaProofAllowsConcurrentAppend(t, true)
	})
}

func testDiskReplicaProofAllowsConcurrentAppend(t *testing.T, promote bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		be := faultbackend.Wrap(backend.Memory())
		cfg := Config{Backend: be, Prefix: "proof-concurrent-append", DiskSeries: true}
		owner := New(cfg)
		var term atomic.Uint64
		cfg.Term = term.Load
		replica := New(cfg)
		a, b := benchSeries(1), benchSeries(2)
		series := []signal.Series{a, b}
		for i := range series {
			payload := replicaSamplePayload(t, series[i],
				replicaTestSample{100, float64(i + 1), 1},
				replicaTestSample{110, float64(i + 2), 1})
			require.NoError(t, owner.ApplyReplicated(payload))
			require.NoError(t, replica.ApplyReplicated(payload))
		}
		require.NoError(t, owner.Flush(ctx))

		entered, resumed := make(chan struct{}), make(chan struct{})
		resume := sync.OnceFunc(func() { close(resumed) })
		defer resume()
		be.Add(faultbackend.Rule{
			Kind: faultbackend.Read, Times: 1,
			Match: func(op faultbackend.Op) bool { return strings.Contains(op.Key, "/c/") },
			Before: func(faultbackend.Op) {
				close(entered)
				<-resumed
			},
		})
		refreshed, applied := make(chan error, 1), make(chan error, 1)
		go func() { refreshed <- replica.RefreshReplica(ctx) }()
		<-entered
		payload := replicaSamplePayload(t, a, replicaTestSample{100, 9, 1})
		go func() { applied <- replica.ApplyReplicated(payload) }()
		synctest.Wait()
		select {
		case err := <-applied:
			require.NoError(t, err)
		default:
			t.Fatal("replica append waited for proof I/O")
		}
		if promote {
			term.Store(1)
		}
		resume()
		require.NoError(t, <-refreshed)
		require.Equal(t, []int64{100, 110, 100}, headTS(replica.head, a))
		require.Equal(t, []float64{1, 2, 9}, replica.head.samples[a.Hash()].values)
		if promote {
			require.Equal(t, []int64{100, 110}, headTS(replica.head, b))
			require.EqualValues(t, 5*SampleBytes, replica.HeadBytes())
		} else {
			require.Empty(t, headTS(replica.head, b))
			require.EqualValues(t, 3*SampleBytes, replica.HeadBytes())
		}
	})
}

func TestDiskReplicaRefreshReusesColumnReads(t *testing.T) {
	t.Parallel()
	be := faultbackend.Wrap(backend.Memory())
	cfg := Config{Backend: be, Prefix: "reuse-replica-columns", DiskSeries: true}
	owner := New(cfg)
	replica := New(cfg)
	for i := range 128 {
		payload := replicaSamplePayload(t, benchSeries(i),
			replicaTestSample{int64(100 + i), float64(i), 1},
			replicaTestSample{int64(300 + i), float64(i * 2), 1},
		)
		require.NoError(t, owner.ApplyReplicated(payload))
		require.NoError(t, replica.ApplyReplicated(payload))
	}
	require.NoError(t, owner.Flush(t.Context()))
	match := func(op faultbackend.Op) bool {
		return op.Kind == faultbackend.Read && strings.Contains(op.Key, "/c/")
	}
	before := be.Count(match)
	require.NoError(t, replica.RefreshReplica(t.Context()))
	require.Zero(t, replica.HeadSampleCount())
	require.LessOrEqual(t, be.Count(match)-before, 10, "a refresh keeps the column readers across series")
}

func TestDiskReplicaRefreshRetainsOnlyCurrentHistoricalCache(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cfg := Config{Backend: backend.Memory(), Prefix: "replica-cache-history", DiskSeries: true, OOOWindow: 1}
	owner, replica := New(cfg), New(cfg)
	s := benchSeries(1)
	payload := replicaSamplePayload(t, s, replicaTestSample{100, 1, 1})
	require.NoError(t, owner.ApplyReplicated(payload))
	require.NoError(t, owner.Flush(ctx))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.NoError(t, replica.ApplyReplicated(payload))
	cache := replica.head.disk.cache
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Zero(t, replica.HeadSampleCount())
	require.Equal(t, 1, replica.SeriesCount())
	require.Same(t, cache, replica.head.disk.cache)
	entry, ok := cache.get(s.Hash())
	require.True(t, ok)
	require.EqualValues(t, 100, entry.newest)
	_, observed, ok := replica.HistoricalSeriesCacheStats()
	require.True(t, ok)
	require.Positive(t, observed.Hits)

	require.NoError(t, owner.ApplyReplicated(replicaSamplePayload(t, s, replicaTestSample{200, 2, 1})))
	require.NoError(t, owner.Flush(ctx))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.NotSame(t, cache, replica.head.disk.cache)
	_, after, ok := replica.HistoricalSeriesCacheStats()
	require.True(t, ok)
	require.GreaterOrEqual(t, after.Hits, observed.Hits)
	accepted, err := replica.Append(s, 150, 3)
	require.NoError(t, err)
	require.False(t, accepted, "a newly published part invalidates an older cached watermark")
}

func TestDiskReplicaRefreshRecountsIdentityWithoutSamples(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cfg := Config{Backend: backend.Memory(), Prefix: "replica-identity-only", DiskSeries: true}
	owner, replica := New(cfg), New(cfg)
	s := benchSeries(1)
	payload := replicaSamplePayload(t, s, replicaTestSample{100, 1, 1})
	require.NoError(t, owner.ApplyReplicated(payload))
	require.NoError(t, owner.Flush(ctx))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.NoError(t, replica.ApplyReplicated(payload))
	replica.head.registerSeries(benchSeries(2))
	require.Equal(t, 2, replica.SeriesCount())

	require.NoError(t, replica.RefreshReplica(ctx))
	require.Zero(t, replica.HeadSampleCount())
	require.Equal(t, 1, replica.SeriesCount())
}

func TestDiskReplicaRefreshRechecksBackfillAfterFutureOnlyHead(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cfg := Config{Backend: backend.Memory(), Prefix: "replica-future-head", DiskSeries: true}
	owner, replica := New(cfg), New(cfg)
	s := benchSeries(1)
	covered := replicaSamplePayload(t, s, replicaTestSample{100, 1, 2}, replicaTestSample{110, 2, 3})
	future := replicaSamplePayload(t, s, replicaTestSample{120, 3, 4}, replicaTestSample{130, 4, 5})
	require.NoError(t, owner.ApplyReplicated(covered))
	require.NoError(t, owner.Flush(ctx))

	require.NoError(t, replica.ApplyReplicated(future))
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 2, replica.HeadSampleCount())

	require.NoError(t, replica.ApplyReplicated(covered))
	require.Equal(t, 4, replica.HeadSampleCount())
	require.NoError(t, replica.RefreshReplica(ctx))
	buf := replica.head.samples[s.Hash()]
	require.NotNil(t, buf)
	require.Equal(t, []int64{120, 130}, buf.ts)
	require.Equal(t, []float64{3, 4}, buf.values)
	require.Equal(t, []float64{4, 5}, buf.weights())

	replica.head.registerSeries(benchSeries(2))
	require.Equal(t, 2, replica.SeriesCount())
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 1, replica.SeriesCount(), "future-only trim still reclaims identity-only entries")
}
