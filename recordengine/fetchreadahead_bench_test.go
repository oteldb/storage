package recordengine_test

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/exemplar"
	"github.com/oteldb/storage/signal/log"
	"github.com/oteldb/storage/signal/profile"
	"github.com/oteldb/storage/signal/trace"
)

type latencyBackend struct {
	backendtest.SizedByteCounter

	delay time.Duration
}

func (b latencyBackend) ReadView(ctx context.Context, key string) ([]byte, error) {
	time.Sleep(b.delay)
	return b.SizedByteCounter.ReadView(ctx, key)
}

func (b latencyBackend) ReadAtAppend(ctx context.Context, dst []byte, key string, offset, size int64) ([]byte, error) {
	time.Sleep(b.delay)
	return backend.ReadAtAppend(ctx, b.SizedByteCounter, dst, key, offset, size)
}

func BenchmarkRecordPartReads(b *testing.B) {
	for _, tc := range []struct {
		name      string
		schema    *recordengine.Schema
		ints      []string
		byteSizes []int
		filtered  bool
		delay     time.Duration
		limit     int
	}{
		{"logs", log.Schema, []string{log.ColObserved, log.ColSeverity, log.ColFlags, log.ColDropped}, []int{4, 192, 16, 8, 0}, false, 0, 0},
		{"logs-top100", log.Schema, []string{log.ColObserved, log.ColSeverity, log.ColFlags, log.ColDropped}, []int{4, 192, 16, 8, 0}, false, 0, 100},
		{"logs-filtered", log.Schema, []string{log.ColObserved, log.ColSeverity, log.ColFlags, log.ColDropped}, []int{4, 192, 16, 8, 0}, true, 0, 0},
		{"logs-latency", log.Schema, []string{log.ColObserved, log.ColSeverity, log.ColFlags, log.ColDropped}, []int{4, 192, 16, 8, 0}, false, 750 * time.Microsecond, 0},
		{"traces-filtered", trace.Schema, []string{trace.ColDuration, trace.ColKind, trace.ColStatusCode, trace.ColParentID, trace.ColNestedLeft, trace.ColNestedRight}, []int{16, 8, 0, 36, 0, 0, 0, 0}, true, 0, 0},
		{"profiles", profile.Schema, []string{profile.ColValue, profile.ColPeriod, profile.ColDuration}, []int{16, 16, 16, 8, 0}, false, 0, 0},
		{"exemplars", exemplar.Schema, []string{exemplar.ColValue}, []int{16, 8, 0}, false, 0, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const parts, rows = 12, 8192
			fs, err := file.New(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			count := backendtest.NewSizedByteCounter(fs)
			var be backend.Backend = count
			if tc.delay > 0 {
				be = latencyBackend{count, tc.delay}
			}
			e := recordengine.New(recordengine.Config{Schema: tc.schema, Backend: be, Prefix: "part-reads", Signal: tc.name})
			ctx := b.Context()
			b.Cleanup(func() { _ = e.Close(context.Background()) })
			identity := signal.Series{}
			batch := &recordengine.Batch{
				Stream: identity.Hash(), Identity: func() signal.Series { return identity },
				Ts: make([]int64, rows), Ints: make([][]int64, len(tc.ints)), Bytes: make([][][]byte, len(tc.byteSizes)),
			}
			for i := range batch.Ints {
				batch.Ints[i] = make([]int64, rows)
			}
			rng := rand.New(rand.NewPCG(15, 19))
			for i, size := range tc.byteSizes {
				batch.Bytes[i] = make([][]byte, rows)
				if size == 0 {
					continue
				}
				for j := range batch.Bytes[i] {
					value := make([]byte, size)
					for n := range value {
						value[n] = byte(rng.Uint32())
					}
					batch.Bytes[i][j] = value
				}
			}
			for part := range parts {
				for row := range rows {
					batch.Ts[row] = int64(part*rows + row)
					for col := range batch.Ints {
						batch.Ints[col][row] = int64(row%7 + col)
					}
					for col, size := range tc.byteSizes {
						if size >= 8 {
							binary.LittleEndian.PutUint64(batch.Bytes[col][row], uint64(part*rows+row))
						}
					}
				}
				if _, err := e.AppendBatch(batch, recordengine.AppendLimits{}); err != nil {
					b.Fatal(err)
				}
				if err := e.Flush(ctx); err != nil {
					b.Fatal(err)
				}
			}

			want := parts * rows
			req := fetch.Request{Start: 0, End: parts*rows - 1, Limit: tc.limit, Reverse: tc.limit > 0}
			if tc.filtered {
				req.AllConditions = true
				req.Conditions = []fetch.Condition{{Column: tc.ints[0], Match: func(v signal.Value) bool { return v.Int() < 4 }}}
				want = parts * (rows/7*4 + min(rows%7, 4))
			}
			if tc.limit > 0 {
				want = tc.limit
			}
			width := 8 * (1 + len(tc.ints))
			for _, n := range tc.byteSizes {
				width += n
			}
			budget := readbudget.New(512 << 20)
			ctx = readbudget.With(ctx, budget)
			run := func() {
				it, err := e.Fetch(ctx, req)
				if err != nil {
					b.Fatal(err)
				}
				got, err := fetch.Drain(ctx, it)
				if err != nil {
					b.Fatal(err)
				}
				if len(got) != 1 || len(got[0].Timestamps) != want {
					b.Fatalf("unexpected results: %d batches, want %d rows", len(got), want)
				}
			}
			run()
			count.Reset()
			b.SetBytes(int64(want * width))
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			if budget.Remaining() != 512<<20 {
				b.Fatalf("leaked read reservation: remaining %d", budget.Remaining())
			}
			b.ReportMetric(float64(count.Bytes())/float64(b.N), "read-B/op")
			b.ReportMetric(float64(budget.Peak()), "reserved-B")
		})
	}
}
