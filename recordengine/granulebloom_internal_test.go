package recordengine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestSharedBloomHashesPreservePartFilter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		mode   BloomMode
		values [][]byte
	}{
		{name: "body", mode: BloomFullText, values: [][]byte{[]byte("service one"), []byte("service two")}},
		{name: "attrs", mode: BloomAttrs, values: [][]byte{
			attrsCell(t, signal.KeyValue{Key: []byte("one"), Value: signal.IntValue(1)}),
			attrsCell(t, signal.KeyValue{Key: []byte("two"), Value: signal.IntValue(2)}),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			col := Column{Name: tc.name, Kind: KindBytes, Codec: chunk.CodecDict, Bloom: tc.mode}
			schema := NewSchema(col)
			cols := newRecordCols(schema, 7, fullSel(schema))
			for _, i := range []int{0, 0, 1, 0, 1, 1, 1} {
				cols.bytes[0].appendCell(tc.values[i])
			}
			want := buildColumnBloom(tc.mode, &cols.bytes[0])
			for _, limit := range []int{1, flushBloomMaxKeys} {
				g := newGranuleBloomWriter(col)
				g.part = newColumnSink(schema, 0)
				g.partLimit = limit
				g.observe(3, tc.values, []uint64{2, 1})
				g.observe(4, tc.values, []uint64{1, 3})
				if limit == 1 {
					require.Nil(t, g.part.bloom, "a capped accumulator must use the whole-column fallback")
				} else {
					require.NotNil(t, g.part.bloom)
				}
				var bb bloomBuilder
				got := flushColumnBloom(&bb, cols, 0, tc.mode, tc.mode == BloomAttrs, g)
				require.Equal(t, want, got.Encode(nil))
				if tc.mode == BloomAttrs {
					require.Equal(t, [][]byte{[]byte("one"), []byte("two")}, cols.keyCache)
				}
			}
		})
	}
}

func TestGranuleBloomPrunesFilteredFetch(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"flush", "horizontal", "vertical", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			spans := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
			t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
			observation, err := obs.New(obs.Config{TracerProvider: provider})
			require.NoError(t, err)
			e := New(Config{
				Backend: be, Prefix: "granule-bloom", Signal: signal.Log.String(), MergeCompression: compress.AlgorithmZSTD,
				Obs:           observation,
				VerticalMerge: mode == "vertical",
				Schema: NewSchema(
					Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText},
					Column{Name: "attrs", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomAttrs},
				),
			})
			initial := e
			t.Cleanup(func() { require.NoError(t, initial.Close(context.Background())) })
			const rows = 24576
			series := signal.Series{}
			common := []byte("regular request")
			needle := []byte("rare token")
			usualAttrs := attrsCell(t,
				signal.KeyValue{Key: []byte("event.id"), Value: signal.IntValue(1)},
				signal.KeyValue{Key: []byte("detail"), Value: signal.StringValue([]byte("routine request"))},
			)
			unusualAttrs := attrsCell(t,
				signal.KeyValue{Key: []byte("event.id"), Value: signal.IntValue(42)},
				signal.KeyValue{Key: []byte("detail"), Value: signal.StringValue([]byte("rare phrase"))},
			)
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
			if mode == "legacy" {
				col := e.cfg.Schema.byteColumn(1)
				for _, p := range e.parts {
					for _, keys := range [][2]string{
						{partBloomKey(p.prefix, col), bloomKey(p.prefix, col.Name)},
						{granuleBloomColumnKey(p.prefix, col.Name, col.Bloom), granuleBloomKey(p.prefix, col.Name)},
					} {
						data, err := be.Read(ctx, keys[0])
						require.NoError(t, err)
						require.NoError(t, be.Write(ctx, keys[1], data))
						require.NoError(t, be.Delete(ctx, keys[0]))
					}
				}
				reopened := New(e.cfg)
				t.Cleanup(func() { require.NoError(t, reopened.Close(context.Background())) })
				require.NoError(t, reopened.LoadParts(ctx))
				require.Len(t, reopened.parts, 2)
				for _, p := range reopened.parts {
					require.Contains(t, p.legacyAttrBlooms, col.Name)
				}
				e = reopened
			}
			if mode == "horizontal" || mode == "vertical" {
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
				_, err := be.Read(ctx, granuleBloomKey(p.prefix, "body"))
				require.NoError(t, err)
				if mode != "legacy" {
					col := e.cfg.Schema.byteColumn(1)
					_, err = be.Read(ctx, granuleBloomColumnKey(p.prefix, col.Name, col.Bloom))
					require.NoError(t, err)
					_, err = be.Read(ctx, granuleBloomKey(p.prefix, col.Name))
					require.ErrorIs(t, err, backend.ErrNotExist)
					_, err = be.Read(ctx, bloomKey(p.prefix, col.Name))
					require.ErrorIs(t, err, backend.ErrNotExist)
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
				if mode == "horizontal" && cond.Column == "body" {
					ended := spans.Ended()
					span := ended[len(ended)-1]
					require.Equal(t, "recordengine.fetch", span.Name())
					attrs := attribute.NewSet(span.Attributes()...)
					for _, key := range []attribute.Key{
						"storage.fetch.part_selection_ns", "storage.fetch.granule_bloom_ns",
						"storage.fetch.frame_decompress_ns", "storage.fetch.filter_ns",
						"storage.fetch.projection_ns", "storage.fetch.results_ns",
					} {
						value, ok := attrs.Value(key)
						require.True(t, ok, "missing %s", key)
						require.GreaterOrEqual(t, value.AsInt64(), int64(0), key)
					}
					for _, key := range []attribute.Key{
						"storage.fetch.frame_reads", "storage.fetch.frame_read_bytes", "storage.fetch.frames_decompressed",
					} {
						value, ok := attrs.Value(key)
						require.True(t, ok, "missing %s", key)
						require.Positive(t, value.AsInt64(), key)
					}
					require.Empty(t, span.Events())
				}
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
			attrSet := attr
			attrSet.Equal = nil
			attrSet.AnyEqual = [][]byte{[]byte("42"), []byte("99")}
			require.Positive(t, read(attrSet, nil))
			word := fetch.Condition{Column: "detail", Tokens: [][]byte{[]byte("rare")},
				Match: func(v signal.Value) bool { return string(v.Str()) == "rare phrase" }}
			wordHints := []fetch.BloomHint{{Column: word.Column, Tokens: word.Tokens}}
			require.Zero(t, read(word, wordHints), "word hints must not cause a false negative")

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
	w.observe(3, [][]byte{[]byte("usual text")}, []uint64{3})
	w.observe(2, [][]byte{[]byte("needle")}, []uint64{2})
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
