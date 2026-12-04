package recordengine

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
)

func unfilteredFileFixture(tb testing.TB, rows int) (*Engine, backendtest.SizedByteCounter, *Batch) {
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
	e := New(Config{Schema: schema, Backend: be, Prefix: "bench/unfiltered"})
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
		input.Bytes[0][i] = bodies[(i/11)%len(bodies)][:]
	}
	if _, err := e.AppendBatch(input, AppendLimits{}); err != nil {
		tb.Fatal(err)
	}
	if err := e.Flush(ctx); err != nil {
		tb.Fatal(err)
	}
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
