package engine

import (
	"testing"

	"github.com/oteldb/storage/index/series"
)

// BenchmarkReplicaTemplateSharedFourShards keeps four hash-partitioned heads
// resident. Each arm uses the same apply and partial refresh path as the
// single-shard benchmark, with one optional immutable pool for all four heads.
func BenchmarkReplicaTemplateSharedFourShards(b *testing.B) {
	const shards = 4
	groups := capturedEngineInput(b)
	var fixtures [shards]replicaTemplateFixture
	for i, input := range groups[:shards] {
		if len(input) < 2*replicaTemplateWidth {
			b.Fatalf("shard %d has %d captured identities", i, len(input))
		}
		old, live := input[:replicaTemplateWidth], input[replicaTemplateWidth:2*replicaTemplateWidth]
		fixtures[i] = buildReplicaTemplateFixture(b, old, old, live)
	}
	for _, policy := range []string{"flat", "templates"} {
		b.Run(policy, func(b *testing.B) {
			b.ReportAllocs()
			var peakBytes, poolBytes, postTrimBytes int64
			for b.Loop() {
				b.StopTimer()
				var pool *series.AttributeTemplates
				if policy == "templates" {
					pool = series.NewAttributeTemplates(8<<20,
						[]byte("instance"), []byte("cpu"), []byte("mode"), []byte("device"),
						[]byte("mountpoint"), []byte("quantile"))
				}
				var engines [shards]*Engine
				for i := range fixtures {
					f := &fixtures[i]
					cfg := f.cfg
					cfg.SeriesTemplates = pool
					e := New(cfg)
					engines[i] = e
					if err := e.LoadPartsReadOnly(b.Context()); err != nil {
						b.Fatal(err)
					}
					if err := e.ApplyReplicated(f.seed); err != nil {
						b.Fatal(err)
					}
					if err := e.RefreshReplica(b.Context()); err != nil {
						b.Fatal(err)
					}
					if got := e.HeadSampleCount(); got != len(f.live) {
						b.Fatalf("shard %d retained %d rows before measurement, want %d", i, got, len(f.live))
					}
				}
				b.StartTimer()
				for i, e := range engines {
					if err := e.ApplyReplicated(fixtures[i].next); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				bytes := pool.SizeBytes()
				for i, e := range engines {
					if got := e.head.series.Len(); got != 2*replicaTemplateWidth {
						b.Fatalf("shard %d registered %d series", i, got)
					}
					bytes += e.head.residentIdentityBytes()
				}
				peakBytes = max(peakBytes, bytes)
				poolBytes = max(poolBytes, pool.SizeBytes())
				b.StartTimer()
				for _, e := range engines {
					if err := e.RefreshReplica(b.Context()); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				bytes = pool.SizeBytes()
				for i, e := range engines {
					if got := e.HeadSampleCount(); got != len(fixtures[i].live) {
						b.Fatalf("shard %d retained %d rows after cleanup, want %d", i, got, len(fixtures[i].live))
					}
					bytes += e.head.residentIdentityBytes()
					e.head.memory.release()
					if err := e.CloseWAL(); err != nil {
						b.Fatal(err)
					}
				}
				postTrimBytes = max(postTrimBytes, bytes)
				b.StartTimer()
			}
			b.ReportMetric(float64(poolBytes), "pool-B")
			b.ReportMetric(float64(peakBytes), "peak-sampled-metadata-B")
			b.ReportMetric(float64(postTrimBytes), "post-trim-metadata-B")
		})
	}
}
