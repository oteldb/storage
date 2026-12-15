package engine

import (
	"bytes"
	"context"
	"runtime/pprof"
	"testing"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

// BenchmarkReplicaRefreshHotPath starts after the primary's parts are already
// present locally. The replica head holds two proved intervals and a live tail.
func BenchmarkReplicaRefreshHotPath(b *testing.B) {
	for _, fixture := range []struct {
		name     string
		series   int
		interval int
		weighted bool
	}{
		{name: "wide", series: 32 << 10, interval: 1},
		{name: "dense_weighted", series: 256, interval: 128, weighted: true},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			cfg, wire := replicaRefreshHotFixture(b, fixture.series, fixture.interval, fixture.weighted)
			labels := pprof.Labels("phase", "replica_refresh")
			for _, mode := range []struct {
				name string
				head bool
				cold bool
				trim bool
			}{
				{name: "idle"},
				{name: "refresh", head: true},
				{name: "cold_refresh", head: true, cold: true},
				{name: "trim", head: true, trim: true},
			} {
				b.Run(mode.name, func(b *testing.B) {
					b.ReportAllocs()
					if mode.head {
						b.SetBytes(int64(fixture.series * fixture.interval * 2 * SampleBytes))
					}
					for b.Loop() {
						b.StopTimer()
						replica := New(cfg)
						if !mode.cold {
							if err := replica.LoadPartsReadOnly(b.Context()); err != nil {
								b.Fatal(err)
							}
						}
						if mode.head {
							if err := replica.ApplyReplicated(wire); err != nil {
								b.Fatal(err)
							}
						}
						b.StartTimer()
						var err error
						pprof.Do(b.Context(), labels, func(ctx context.Context) {
							if mode.trim {
								replica.mu.Lock()
								_, err = replica.trimDiskReplicaLocked(ctx)
								replica.mu.Unlock()
								return
							}
							err = replica.RefreshReplica(ctx)
						})
						b.StopTimer()
						if err != nil {
							b.Fatal(err)
						}
						want := 0
						if mode.head {
							want = fixture.series * fixture.interval
						}
						if got := replica.HeadSampleCount(); got != want {
							b.Fatalf("replica head rows: got %d, want %d", got, want)
						}
						replica.head.memory.release()
						if err := replica.CloseWAL(); err != nil {
							b.Fatal(err)
						}
						b.StartTimer()
					}
					if mode.head {
						b.ReportMetric(float64(b.N*fixture.series*fixture.interval*2)/b.Elapsed().Seconds(), "retired/s")
					}
				})
			}
		})
	}
}

func replicaRefreshHotFixture(b *testing.B, seriesCount, interval int, weighted bool) (Config, []byte) {
	b.Helper()
	be, err := backendfile.New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	journal, err := wal.Create(b.TempDir(), 0)
	if err != nil {
		b.Fatal(err)
	}
	cfg := Config{
		Backend: be, Prefix: "replica-refresh-hotpath", DiskSeries: true, WAL: journal,
		WriterID: "primary", Term: func() uint64 { return 7 }, PrivateSeriesBackend: true,
		MetricSeriesChunks: true, SeparateSeries: true,
		AsyncPressureFlush: true, PressureGenerations: 2, HeadRotationBytes: 192 << 20,
		ResidentHeadBytes: 512 << 20,
	}
	owner := New(cfg)
	b.Cleanup(func() {
		if err := owner.CloseWAL(); err != nil {
			b.Error(err)
		}
	})
	const published = 3
	series := make([]signal.Series, seriesCount)
	for i := range series {
		series[i] = benchSeries(i)
	}

	for part := range published {
		wire := replicaRefreshHotFrames(b, series, interval, weighted, part, part+1)
		if err := owner.ApplyReplicated(wire); err != nil {
			b.Fatal(err)
		}
		if err := owner.Flush(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
	cfg.WAL, cfg.WriterID, cfg.Term = nil, "replica", func() uint64 { return 0 }
	return cfg, replicaRefreshHotFrames(b, series, interval, weighted, 1, published+1)
}

func replicaRefreshHotFrames(
	b *testing.B, series []signal.Series, interval int, weighted bool, begin, end int,
) []byte {
	b.Helper()
	var raw bytes.Buffer
	w := wal.NewWriter(&raw)
	rows := interval * (end - begin)
	ts, values := make([]int64, rows), make([]float64, rows)
	var weights []float64
	if weighted {
		weights = make([]float64, rows)
	}
	for i := range series {
		s := &series[i]
		id := s.Hash()
		if err := w.WriteSeries(id, *s); err != nil {
			b.Fatal(err)
		}
		for j := range rows {
			n := begin*interval + j
			ts[j] = int64(n)*15_000_000_000 + int64(i%1000)
			values[j] = float64(i + n)
			if weighted {
				weights[j] = 1.25 + float64(n%4)
			}
		}
		var err error
		if weighted {
			err = w.WriteSamplesSF(id, ts, values, weights)
		} else {
			err = w.WriteSamples(id, ts, values)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	return raw.Bytes()
}
