package recordengine

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
)

func unfilteredFileFixture(tb testing.TB, rows int) (*Engine, backendtest.SizedByteCounter, *Batch) {
	tb.Helper()
	return fileProjectionFixture(tb, rows, Config{}, false)
}

func fileProjectionFixture(tb testing.TB, rows int, cfg Config, uniqueBodies bool) (*Engine, backendtest.SizedByteCounter, *Batch) {
	tb.Helper()
	const bodyBytes = 192
	ctx := tb.Context()
	fs, err := file.New(tb.TempDir())
	if err != nil {
		tb.Fatal(err)
	}
	be := backendtest.NewSizedByteCounter(fs)
	schema := NewSchema(
		Column{Name: "status", Kind: KindInt64, Codec: chunk.CodecT64},
		Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict},
	)
	cfg.Schema, cfg.Backend, cfg.Prefix = schema, be, "bench/unfiltered"
	if uniqueBodies {
		cfg.Backend = backend.Cached(be, 64<<20)
	}
	e := New(cfg)
	ts := make([]int64, rows)
	input := testBatchColumns(schema, ts)
	rng := rand.New(rand.NewPCG(42, 17))
	bodies := make([][bodyBytes]byte, 128)
	for i := range bodies {
		for j := range bodies[i] {
			bodies[i][j] = byte(rng.Uint32())
		}
	}
	for i := range ts {
		ts[i] = int64(i)
		input.Ints[0][i] = int64(200 + i%19)
		body := bodies[(i/11)%len(bodies)][:]
		if uniqueBodies {
			body = slices.Clone(body)
			binary.LittleEndian.PutUint64(body[len(body)-8:], uint64(i))
		}
		input.Bytes[0][i] = body
	}
	if _, err := e.AppendBatch(input, AppendLimits{}); err != nil {
		tb.Fatal(err)
	}
	if err := e.Flush(ctx); err != nil {
		tb.Fatal(err)
	}
	if cfg.MergeCompression != compress.AlgorithmNone {
		if err := e.Merge(ctx, 0); err != nil {
			tb.Fatal(err)
		}
	}
	tb.Cleanup(func() { _ = e.Close(context.Background()) })
	return e, be, input
}

func BenchmarkUnfilteredFileRead(b *testing.B) {
	const rows, width = 128 << 10, 256
	e, be, _ := unfilteredFileFixture(b, rows)
	for _, budgeted := range []bool{false, true} {
		for _, window := range []struct {
			name      string
			at, count int
		}{
			{name: "narrow", at: rows / 2, count: width},
			{name: "quarter", at: rows / 2, count: rows / 4},
			{name: "wide", at: 0, count: rows},
		} {
			b.Run(fmt.Sprintf("%s/budgeted=%t", window.name, budgeted), func(b *testing.B) {
				ctx := b.Context()
				budget := readbudget.New(512 << 20)
				if budgeted {
					ctx = readbudget.With(ctx, budget)
				}
				request := fetch.Request{Start: int64(window.at), End: int64(window.at + window.count - 1)}
				b.ReportAllocs()
				// Warm the marks so timed reads represent steady queries over immutable data.
				e.parts[0].granuleTimes(ctx)
				be.Reset()
				for b.Loop() {
					it, err := e.Fetch(ctx, request)
					if err != nil {
						b.Fatal(err)
					}
					got, err := fetch.Drain(ctx, it)
					if err != nil {
						b.Fatal(err)
					}
					if len(got) != 1 || len(got[0].Timestamps) != window.count {
						b.Fatal("unexpected number of projected rows")
					}
				}
				b.ReportMetric(float64(be.Bytes())/float64(b.N), "read-B/op")
				if budgeted {
					b.ReportMetric(float64(budget.Peak()), "reserved-B")
				}
			})
		}
	}
}

func BenchmarkRecordDecodeCache(b *testing.B) {
	const rows, width, budgetBytes = 128 << 10, 256, 32 << 20
	for _, shape := range []struct {
		name    string
		windows int
		rows    int
	}{
		{name: "repeated", windows: 1, rows: width},
		{name: "rotating", windows: 16, rows: width},
		{name: "wide", windows: 1, rows: rows / 4},
	} {
		for _, maxBytes := range []int64{0, budgetBytes} {
			b.Run(fmt.Sprintf("%s/cache=%t", shape.name, maxBytes > 0), func(b *testing.B) {
				cache := block.NewScanCache(maxBytes)
				e, be, _ := fileProjectionFixture(b, rows, Config{
					MergeCompression: compress.AlgorithmZSTD, ScanCache: cache,
				}, true)
				ctx := readbudget.With(b.Context(), readbudget.New(256<<20))
				fetchWindow := func(start int64) {
					it, err := e.Fetch(ctx, fetch.Request{Start: start, End: start + int64(shape.rows) - 1, Recycle: true})
					if err != nil {
						b.Fatal(err)
					}
					got, err := fetch.Drain(ctx, it)
					if err != nil {
						b.Fatal(err)
					}
					if len(got) != 1 || len(got[0].Timestamps) != shape.rows || got[0].Timestamps[0] != start {
						b.Fatal("unexpected rows")
					}
					got[0].Release()
				}
				for i := range shape.windows {
					fetchWindow(int64(rows/2 + i*1024))
				}
				before := cache.Stats()
				be.Reset()
				b.ReportAllocs()
				b.SetBytes(int64(shape.rows * (192 + 16)))
				i := 0
				for b.Loop() {
					fetchWindow(int64(rows/2 + i*1024))
					i = (i + 1) % shape.windows
				}
				after := cache.Stats()
				b.ReportMetric(float64(be.Bytes())/float64(b.N), "read-B/op")
				b.ReportMetric(float64(after.Bytes), "cache-B")
				b.ReportMetric(float64(after.Hits-before.Hits)/float64(b.N), "cache-hits/op")
				b.ReportMetric(float64(after.Misses-before.Misses)/float64(b.N), "cache-misses/op")
			})
		}
	}
}
