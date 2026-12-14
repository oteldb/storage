package engine

import (
	"testing"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

func BenchmarkReplicaCatalogCacheReplacement(b *testing.B) {
	const count = 16384
	ctx := b.Context()
	be := backend.Memory()
	cfg := Config{Backend: be, Prefix: "bench-replica-cache", DiskSeries: true}
	owner := New(cfg)
	series := make([]signal.Series, count)
	ids, ts, values := make([]signal.SeriesID, count), make([]int64, count), make([]float64, count)
	for i := range series {
		series[i] = benchSeries(i)
		ids[i] = series[i].Hash()
	}
	at := func(t int64) {
		for i := range ts {
			ts[i] = t
		}
	}
	write := func(t int64) []byte {
		b.Helper()
		at(t)
		acc, err := owner.AppendBatch(ids, ts, values, nil, func(i int) signal.Series { return series[i] }, AppendLimits{})
		if err != nil || acc.Accepted != count {
			b.Fatalf("seed accepted %d of %d: %v", acc.Accepted, count, err)
		}
		if err := owner.Flush(ctx); err != nil {
			b.Fatal(err)
		}
		raw, err := be.Read(ctx, owner.indexKey())
		if err != nil {
			b.Fatal(err)
		}
		return raw
	}
	old, next := write(100), write(200)
	cfg.Term = func() uint64 { return 0 }
	b.ReportAllocs()
	b.SetBytes(count * SampleBytes)
	for b.Loop() {
		b.StopTimer()
		if err := be.Write(ctx, owner.indexKey(), old); err != nil {
			b.Fatal(err)
		}
		replica := New(cfg)
		if err := replica.RefreshReplica(ctx); err != nil {
			b.Fatal(err)
		}
		at(300)
		acc, err := replica.AppendBatch(ids, ts, values, nil, func(i int) signal.Series { return series[i] }, AppendLimits{})
		if err != nil || acc.Accepted != count {
			b.Fatalf("replica accepted %d of %d: %v", acc.Accepted, count, err)
		}
		if err := be.Write(ctx, owner.indexKey(), next); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := replica.RefreshReplica(ctx); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if got := replica.HeadSampleCount(); got != count {
			b.Fatalf("replica retained %d of %d unflushed samples", got, count)
		}
		replica.head.memory.release()
		if err := replica.CloseWAL(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}
