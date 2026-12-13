package engine

import (
	"testing"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

func BenchmarkDiskReplicaRefreshTrim(b *testing.B) {
	const count = 4096
	ctx := b.Context()
	cfg := Config{Backend: backend.Memory(), Prefix: "bench-replica-trim", DiskSeries: true}
	owner := New(cfg)
	series := make([]signal.Series, count)
	ids := make([]signal.SeriesID, 2*count)
	ts := make([]int64, len(ids))
	vs := make([]float64, len(ids))
	for i := range series {
		series[i] = benchSeries(i)
		id := series[i].Hash()
		ids[2*i], ids[2*i+1] = id, id
		ts[2*i], ts[2*i+1] = int64(i), int64(i)+count
		vs[2*i], vs[2*i+1] = float64(i), float64(i+1)
	}

	for range 2 {
		res, err := owner.AppendBatch(ids, ts, vs, nil, func(i int) signal.Series { return series[i/2] }, AppendLimits{})
		if err != nil || res.Accepted != len(ids) {
			b.Fatalf("seed accepted %d of %d: %v", res.Accepted, len(ids), err)
		}
		if err := owner.Flush(ctx); err != nil {
			b.Fatal(err)
		}
	}
	replica := New(cfg)
	if err := replica.LoadPartsReadOnly(ctx); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(ids)) * SampleBytes)
	for b.Loop() {
		b.StopTimer()
		for i := range series {
			replica.head.registerSeries(series[i])
			replica.head.replaySamples(ids[2*i], ts[2*i:2*i+2], vs[2*i:2*i+2])
		}
		b.StartTimer()
		if err := replica.RefreshReplica(ctx); err != nil {
			b.Fatal(err)
		}
		if replica.HeadSampleCount() != 0 {
			b.Fatal("replica retained samples already proved in parts")
		}
	}
	b.ReportMetric(float64(b.N*len(ids))/b.Elapsed().Seconds(), "samples/s")
}
