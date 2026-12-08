package recordengine

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/signal"
)

func BenchmarkPagedGranuleBloomMerge(b *testing.B) {
	for _, interleaved := range []bool{false, true} {
		name := "aligned"
		if interleaved {
			name = "interleaved"
		}
		b.Run(name, func(b *testing.B) {
			for _, reuse := range []bool{false, true} {
				name := "rebuild"
				if reuse {
					name = "reuse"
				}
				b.Run(name, func(b *testing.B) { benchmarkPagedGranuleBloomMerge(b, interleaved, reuse) })
			}
		})
	}
}

func benchmarkPagedGranuleBloomMerge(b *testing.B, interleaved, reuse bool) {
	b.Helper()
	ctx := b.Context()
	be, err := file.New(b.TempDir())
	require.NoError(b, err)
	const column = "body"
	e := New(Config{
		Signal: "log", Prefix: "logs",
		Schema:  NewSchema(Column{Name: column, Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
		Backend: be, MergeMemoryBytes: -1, MinFreeBytes: -1, MinFreeInodes: -1,
		MergeCompression: compress.AlgorithmZSTD, MergeCompressionLevel: compress.LevelBest,
		LogMerge: LogMergeConfig{Small: LogMergeTier{
			BodyChunkBytes: 2 << 20, BodyBloom: BodyBloomPaged, BloomBudgetPercent: 100,
		}},
	})
	b.Cleanup(func() { require.NoError(b, e.Close(context.Background())) })

	const rows, width = 16 << 10, 1024
	var id signal.Series
	for source := range 2 {
		batch := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
		for i := range rows {
			ts := 1 + source*rows + i
			if interleaved {
				ts = 1 + i*2 + source
			}
			body := make([]byte, 0, width)
			body = fmt.Appendf(body, " event%08x repository%08x commit%08x ", ts, ts%4096, ts*293)
			for len(body) < width {
				body = append(body, " merge telemetry application request archive processing field "...)
			}
			batch.Ts = append(batch.Ts, int64(ts))
			batch.Bytes[0] = append(batch.Bytes[0], body[:width])
		}
		_, err := e.AppendBatch(&batch, AppendLimits{})
		require.NoError(b, err)
		require.NoError(b, e.Flush(ctx))
	}
	src := make([]*part, 0, len(e.parts))
	for _, input := range e.parts {
		out, err := e.compactParts(ctx, []*part{input}, minInt64, 1<<30, nil)
		require.NoError(b, err)
		require.Len(b, out, 1)
		p := out[0]
		src = append(src, p)
		b.Cleanup(p.closeReaders)
		key := bloomDirectoryKey(p.prefix, column)
		_, err = be.Read(ctx, key)
		require.NoError(b, err)
		if !reuse {
			require.NoError(b, be.Delete(ctx, key))
		}
	}
	require.NotNil(b, e.mergeBlooms(src, minInt64, 1<<30)[0])
	b.SetBytes(2 * rows * width)
	b.ReportAllocs()
	for b.Loop() {
		out, err := e.compactParts(ctx, src, minInt64, 1<<30, nil)
		require.NoError(b, err)
		require.Len(b, out, 1)
		b.StopTimer()
		out[0].closeReaders()
		require.NoError(b, deletePart(ctx, be, out[0].prefix))
		b.StartTimer()
	}
}
