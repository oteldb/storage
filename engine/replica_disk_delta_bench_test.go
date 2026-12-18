package engine

import (
	"testing"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func BenchmarkReplicaRefreshAddedPart(b *testing.B) {
	ctx := b.Context()
	be, err := backendfile.New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	cfg := Config{Backend: be, Prefix: "replica-delta-bench", SeparateSeries: true,
		DiskSeries: true, MetricSeriesChunks: true, PrivateSeriesBackend: true,
		WriterID: "owner", Term: func() uint64 { return 1 }}
	owner := New(cfg)
	if err := owner.LoadPartsUnclaimed(ctx); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := owner.CloseWAL(); err != nil {
			b.Error(err)
		}
	})
	const count, parts, added = 8192, 4, 128
	appendPart := func(first, n int, timestamp int64) {
		b.Helper()
		series := make([]signal.Series, n)
		ids := make([]signal.SeriesID, n)
		ts, values := make([]int64, n), make([]float64, n)
		for i := range n {
			series[i] = benchSeries(first + i)
			ids[i], ts[i], values[i] = series[i].Hash(), timestamp, 1
		}
		result, err := owner.AppendBatch(ids, ts, values, nil, func(i int) signal.Series {
			return series[i]
		}, AppendLimits{})
		if err != nil || result.Accepted != n {
			b.Fatalf("accepted %d of %d: %v", result.Accepted, n, err)
		}
		if err := owner.Flush(ctx); err != nil {
			b.Fatal(err)
		}
	}
	for i := range parts {
		appendPart(i*count, count, 100+int64(i))
	}
	key := owner.indexKey()
	before, err := be.Read(ctx, key)
	if err != nil {
		b.Fatal(err)
	}
	appendPart(parts*count-added/2, added, 200)
	after, err := be.Read(ctx, key)
	if err != nil {
		b.Fatal(err)
	}
	cfg.WriterID, cfg.Term = "replica", func() uint64 { return 0 }
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		if err := be.Write(ctx, key, before); err != nil {
			b.Fatal(err)
		}
		replica := New(cfg)
		if err := replica.LoadPartsReadOnly(ctx); err != nil {
			b.Fatal(err)
		}
		if err := be.Write(ctx, key, after); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := replica.RefreshReplica(ctx); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if got, want := replica.SeriesCount(), parts*count+added/2; got != want {
			b.Fatalf("counted %d series, want %d", got, want)
		}
		if err := replica.CloseWAL(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(added, "changed-series")
}
