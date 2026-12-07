package recordengine

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestBloomPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		allowance int64
	}{
		{name: "complete", allowance: 2 << 20},
		{name: "over budget", allowance: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			key, dirKey := tc.name+"/pages", tc.name+"/directory"
			w := bloomPagesWriter{backend: be, open: func() (backend.ObjectWriter, error) {
				return backend.CreateObjectDeferred(ctx, be, key)
			}}
			defer w.abort()
			f := bloom.New(32<<10, 0.01)
			f.Add([]byte("matches"))
			const leaves = 18
			for range leaves {
				w.append(4, f.Encode(nil))
			}
			w.append(3, nil) // omitted filter is a possible match.
			require.NoError(t, w.finish(ctx, dirKey, tc.allowance))
			if tc.allowance == 1 {
				_, err := be.Read(ctx, dirKey)
				require.ErrorIs(t, err, backend.ErrNotExist)
				_, err = be.Read(ctx, key)
				require.ErrorIs(t, err, backend.ErrNotExist)
				return
			}

			dir, err := be.Read(ctx, dirKey)
			require.NoError(t, err)
			require.True(t, validBloomDirectory(dir, leaves*4+3))
			require.Greater(t, len(dir), len(bloomDirectoryTag)+bloomDirectoryEntry+4)
			require.False(t, validBloomDirectory(dir, leaves*4))
			entries := dir[len(bloomDirectoryTag) : len(dir)-4]
			absent := []fetch.Condition{{Tokens: [][]byte{[]byte("absent")}}}
			dst := make([]rowRange, 0, leaves)
			for len(entries) != 0 {
				lo, hi, size, offset := decodeBloomPageEntry(entries)
				entries = entries[bloomDirectoryEntry:]
				page, err := backend.ReadAt(ctx, be, key, offset, size)
				require.NoError(t, err)
				dst = appendBloomRejectsInRange(dst, page, lo, hi, BloomFullText, absent)
				page[granuleBloomHeader] ^= 1
				require.Empty(t, appendBloomRejectsInRange(make([]rowRange, 0, 1), page, lo, hi, BloomFullText, absent),
					"a damaged page leaves its range searchable")
			}
			covered := 0
			for _, r := range dst {
				covered += r.end - r.start
			}
			require.Equal(t, leaves*4, covered)
		})
	}
}

func TestMergedPagedBodyBloomLeavesMatchesSearchable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	const column = "body"
	e := New(Config{
		Signal: "log", Prefix: "logs",
		Schema:  NewSchema(Column{Name: column, Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
		Backend: be, MergeMemoryBytes: -1, MinFreeBytes: -1, MinFreeInodes: -1,
		MergeCompression: compress.AlgorithmZSTD,
		LogMerge: LogMergeConfig{Small: LogMergeTier{
			BodyChunkBytes: 256, BodyBloom: BodyBloomPaged, BloomBudgetPercent: 100,
		}},
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	id := signal.Series{}
	var ts int64
	for range 3 {
		b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
		for range 200 {
			ts++
			body := fmt.Appendf(nil, " ordinary log %d ", ts)
			if ts == 250 {
				body = []byte(" this has a needle ")
			}
			b.Ts = append(b.Ts, ts)
			b.Bytes[0] = append(b.Bytes[0], body)
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	require.NoError(t, e.Merge(ctx, 0))
	require.Len(t, e.parts, 1)
	const needle = " needle "
	predicate := fetch.TextPredicate{Op: fetch.TextContains, Value: needle}
	match, err := predicate.Compile()
	require.NoError(t, err)
	req := fetch.Request{Start: 1, End: ts, Projection: []string{column}, AllConditions: true, Conditions: []fetch.Condition{
		{Column: column, PhysicalColumn: true, Text: &predicate, Match: match, Tokens: [][]byte{[]byte("needle")}},
	}}
	query := func() []int64 {
		it, err := e.Fetch(readbudget.With(ctx, readbudget.New(64<<20)), req)
		require.NoError(t, err)
		defer func() { require.NoError(t, it.Close()) }()
		var rows []int64
		for {
			b, err := it.Next(ctx)
			if errors.Is(err, io.EOF) {
				return rows
			}
			require.NoError(t, err)
			rows = append(rows, b.Timestamps...)
			b.Release()
		}
	}
	p := e.parts[0]
	dir, err := be.Read(ctx, bloomDirectoryKey(p.prefix, column))
	require.NoError(t, err)
	require.True(t, validBloomDirectory(dir, 600))
	rows := query()
	require.Len(t, rows, 1)
	require.EqualValues(t, 250, rows[0])
	require.NoError(t, be.Delete(ctx, bloomPagesKey(p.prefix, column)))
	rows = query()
	require.Len(t, rows, 1, "a missing optional filter must fall back to scanning")
	require.EqualValues(t, 250, rows[0])
}

func FuzzBloomDirectory(f *testing.F) {
	dir := []byte(bloomDirectoryTag)
	dir = binary.LittleEndian.AppendUint32(dir, 0)
	dir = binary.LittleEndian.AppendUint32(dir, 123)
	dir = binary.LittleEndian.AppendUint32(dir, 16)
	dir = binary.LittleEndian.AppendUint64(dir, 0)
	dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum(dir, granuleBloomChecksum))
	f.Add(dir)
	f.Add([]byte("GBP1"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !validBloomDirectory(data, 123) {
			return
		}
		for entries := data[len(bloomDirectoryTag) : len(data)-4]; len(entries) > 0; entries = entries[bloomDirectoryEntry:] {
			lo, hi, size, offset := decodeBloomPageEntry(entries)
			require.GreaterOrEqual(t, lo, 0)
			require.Greater(t, hi, lo)
			require.LessOrEqual(t, hi, 123)
			require.Positive(t, size)
			require.GreaterOrEqual(t, offset, int64(0))
		}
	})
}
