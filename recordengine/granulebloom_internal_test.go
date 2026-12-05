package recordengine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestGranuleBloomPrunesFilteredFetch(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"flush", "horizontal", "vertical"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			e := New(Config{
				Backend: be, Prefix: "granule-bloom", Signal: signal.Log.String(), MergeCompression: compress.AlgorithmZSTD,
				VerticalMerge: mode == "vertical",
				Schema: NewSchema(
					Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText},
					Column{Name: "attrs", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomAttrs},
				),
			})
			t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
			const rows = 24576
			series := signal.Series{}
			common := []byte("regular request")
			needle := []byte("rare token")
			usualAttrs := attrsCell(t, signal.KeyValue{Key: []byte("event.id"), Value: signal.IntValue(1)})
			unusualAttrs := attrsCell(t, signal.KeyValue{Key: []byte("event.id"), Value: signal.IntValue(42)})
			for part := range 2 {
				batch := Batch{Stream: series.Hash(), Identity: func() signal.Series { return series }, Bytes: make([][][]byte, 2)}
				for i := range rows {
					body, attrs := common, usualAttrs
					if i == rows/2 {
						body, attrs = needle, unusualAttrs
					}
					batch.Bytes[0] = append(batch.Bytes[0], body)
					batch.Bytes[1] = append(batch.Bytes[1], attrs)
					batch.Ts = append(batch.Ts, streamedDay+int64(part*rows+i))
				}
				_, err := e.AppendBatch(&batch, AppendLimits{})
				require.NoError(t, err)
				require.NoError(t, e.Flush(ctx))
			}
			if mode != "flush" {
				src := e.parts
				grant := &mergeGrant{bytes: 512 << 20}
				var out []*part
				var err error
				if mode == "vertical" {
					out, err = e.compactVertical(ctx, src, minInt64, 0, grant)
				} else {
					out, err = e.compactStreamed(ctx, src, minInt64, 0, grant, nil)
				}
				require.NoError(t, err)
				require.Len(t, out, 1)
				e.parts = out
				for _, p := range src {
					t.Cleanup(p.closeReaders)
				}
			}
			for _, p := range e.parts {
				for _, col := range []string{"body", "attrs"} {
					_, err := be.Read(ctx, granuleBloomKey(p.prefix, col))
					require.NoError(t, err)
				}
			}
			// Body tokens arrive separately from the exact matcher on the split query path.
			bodyMatch, err := (fetch.TextPredicate{Op: fetch.TextContains, Value: "rare token"}).Compile()
			require.NoError(t, err)
			body := fetch.Condition{Column: "body", Match: bodyMatch}
			attr := fetch.Condition{Column: "event.id", Equal: &fetch.EqualMatcher{Name: "event.id", Value: "42"},
				Match: func(v signal.Value) bool { return v.Int() == 42 }}
			read := func(cond fetch.Condition, hints []fetch.BloomHint) int64 {
				qctx, trace := profile.WithCollector(ctx)
				qctx = readbudget.With(qctx, readbudget.New(64<<20))
				it, err := e.Fetch(qctx, fetch.Request{
					Start: streamedDay, End: streamedDay + 2*rows, AllConditions: true,
					Conditions: []fetch.Condition{cond}, BloomHints: hints,
				})
				require.NoError(t, err)
				batches, err := fetch.Drain(qctx, it)
				require.NoError(t, err)
				require.Len(t, batches, 1)
				defer batches[0].Release()
				require.Equal(t, []int64{streamedDay + rows/2, streamedDay + rows + rows/2}, batches[0].Timestamps)
				for _, node := range trace.Root().Children {
					if node.Name == "recordengine.fetch" {
						return node.Counters["granule_bloom_rows_skipped"]
					}
				}
				t.Fatal("fetch profile is missing")
				return 0
			}
			hints := []fetch.BloomHint{{Column: "body", Tokens: [][]byte{[]byte("rare")}}}
			require.Positive(t, read(body, hints))
			require.Positive(t, read(attr, nil))
			// An optional index is safe to lose or corrupt, including its row boundaries.
			for _, p := range e.parts {
				key := granuleBloomKey(p.prefix, "body")
				data, err := be.Read(ctx, key)
				require.NoError(t, err)
				data[granuleBloomHeader] ^= 1
				require.NoError(t, be.Write(ctx, key, data))
			}
			require.Zero(t, read(body, hints))
		})
	}
}

func FuzzGranuleBloomRejects(f *testing.F) {
	ctx := context.Background()
	be := backend.Memory()
	w := newGranuleBloomWriter(Column{Codec: chunk.CodecDict, Bloom: BloomFullText})
	w.observe(3, [][]byte{[]byte("usual text")})
	w.observe(2, [][]byte{[]byte("needle")})
	if err := w.write(ctx, be, "test", "body"); err != nil {
		f.Fatal(err)
	}
	seed, err := be.Read(ctx, granuleBloomKey("test", "body"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var dst [16]rowRange
		for _, span := range appendBloomRejects(dst[:0], data, 5, BloomFullText,
			[]fetch.Condition{{Tokens: [][]byte{[]byte("needle")}}}) {
			if span.start < 0 || span.end > 5 || span.end <= span.start {
				t.Fatalf("out of bounds rejected span: %+v", span)
			}
		}
	})
}
