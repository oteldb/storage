package block

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

func TestPagedMetricDirectory(t *testing.T) {
	t.Parallel()
	for _, alg := range []compress.Algorithm{compress.AlgorithmLZ4, compress.AlgorithmZSTD} {
		t.Run(alg.String(), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			b, err := file.New(t.TempDir())
			require.NoError(t, err)
			w := NewStreamWriterTo(ctx, b, "p", WithIndependentGroups(), WithGranuleSize(64), WithSortKey("ts"), WithCompression(alg))
			defer w.Abort()
			require.NoError(t, w.AddColumn(Column{Name: "ts", Kind: KindInt64, Codec: chunk.CodecDoDScaled, Block: true}))
			require.NoError(t, w.AddColumn(Column{Name: "v", Kind: KindFloat64, Codec: chunk.CodecFloatGroups, Block: true}))
			starts := make([]int, 0, 3*metricPageChunks+2)
			var times []int64
			var values []float64
			for i := range 3*metricPageChunks + 1 {
				starts = append(starts, len(times))
				n := len(times)
				for j := range 1 + i%5 {
					times = append(times, int64(i*64+j))
					values = append(values, float64(i*64+j)/3)
				}
				require.NoError(t, w.AppendInt64(0, times[n:]))
				require.NoError(t, w.AppendFloat64Group(1, values[n:], true))
				require.NoError(t, w.EndGroup())
			}
			starts = append(starts, len(times))
			require.NoError(t, WriteStreamPart(ctx, b, "p", w))
			r, err := OpenPart(ctx, b, "p")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			for _, name := range []string{"ts", "v"} {
				desc, ok := r.ColumnDescByName(name)
				require.True(t, ok)
				require.True(t, desc.PagedDir)
				// Select one range straddling a page boundary and another after a gap.
				subset := []MetricPageRange{
					{starts[metricPageChunks-1], starts[metricPageChunks+1]},
					{starts[3*metricPageChunks], len(times)},
				}
				d, err := r.OpenMetricPages(ctx, name, subset)
				require.NoError(t, err)
				require.Len(t, d.paged.dirs, 3)
				_, err = d.BlockForRow(starts[2*metricPageChunks])
				require.ErrorIs(t, err, ErrCorrupt)
				full, err := r.ColumnBlocks(ctx, name)
				require.NoError(t, err)
				require.Equal(t, full.NumBlocks(), d.NumBlocks())
				for _, chunk := range []int{metricPageChunks - 1, metricPageChunks, 3 * metricPageChunks, metricPageChunks - 1} {
					lo, hi := d.BlockSpan(chunk)
					require.Equal(t, starts[chunk], lo)
					require.Equal(t, starts[chunk+1], hi)
					got, err := d.BlockForRow(hi - 1)
					require.NoError(t, err)
					require.Equal(t, chunk, got)
					if name == "ts" {
						begin, end, ok := d.BlockTimeBounds(chunk)
						require.True(t, ok)
						require.Equal(t, times[lo], begin)
						require.Equal(t, times[hi-1], end)
						ts, err := d.DecodeInt64(chunk)
						require.NoError(t, err)
						require.Equal(t, times[lo:hi], ts)
						cursor, err := d.Int64Cursor(chunk)
						require.NoError(t, err)
						for _, want := range times[lo:hi] {
							got, err := cursor.Next()
							require.NoError(t, err)
							require.Equal(t, want, got)
						}
					} else {
						v, err := d.DecodeFloat64(chunk)
						require.NoError(t, err)
						requireFloatBits(t, values[lo:hi], v)
					}
				}
				c, err := r.Column(ctx, name)
				require.NoError(t, err)
				if name == "ts" {
					ts, err := c.Int64(nil)
					require.NoError(t, err)
					require.Equal(t, times, ts)
				} else {
					v, err := c.Float64(nil)
					require.NoError(t, err)
					requireFloatBits(t, values, v)
				}
			}

			key := columnKey("p", r.byName["ts"])
			raw, err := b.Read(ctx, key)
			require.NoError(t, err)
			raw[len(raw)-footerLenBytes-1] ^= 1
			require.NoError(t, b.Write(ctx, key, raw))
			_, err = r.OpenMetricPages(ctx, "ts", []MetricPageRange{{0, 1}})
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}

func FuzzCompactMetricDirectoryPage(f *testing.F) {
	f.Add([]byte("truncated"))
	f.Add(packCompactDir(nil, appendDirCRC([]byte{1, 1, 1, 1, 1, 0, 0, 0, 0, 1, 1}), nil))
	f.Fuzz(func(_ *testing.T, b []byte) {
		chk := dirCheck{checked: true, rows: 1, maxBlockRows: 1, sizing: &ColumnSizing{MaxFrameBytes: 4, MaxFrameRaw: 4, MaxGranuleRaw: 4}}
		table := metricPageTable{index: make([]byte, metricPageSlot), rows: 1, chunks: 1, frameBytes: 1, dirBytes: int64(len(b))}
		_, _ = table.decode(0, b, chk)
	})
}

func TestMetricPagingPreservesVariableByteColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, err := file.New(t.TempDir())
	require.NoError(t, err)
	w := NewStreamWriterTo(ctx, b, "bytes", WithGranuleSize(64), WithSizingStats())
	defer w.Abort()
	require.NoError(t, w.AddColumn(Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecBytesRaw, Block: true}))
	require.NoError(t, w.BoundByteGranules(0, 3))
	values := make([][]byte, metricPageChunks+1)
	for i := range values {
		values[i] = []byte{byte(i), byte(i >> 8), 'x'}
	}
	require.NoError(t, w.AppendBytes(0, values))
	require.NoError(t, WriteStreamPart(ctx, b, "bytes", w))
	r, err := OpenPart(ctx, b, "bytes")
	require.NoError(t, err)
	defer r.Close()
	desc, ok := r.ColumnDescByName("body")
	require.True(t, ok)
	require.Greater(t, desc.Sizing.NumGranules, int64(metricPageChunks))
	require.False(t, desc.PagedDir)
	c, err := r.Column(ctx, "body")
	require.NoError(t, err)
	decoded, err := c.Bytes()
	require.NoError(t, err)
	require.Equal(t, len(values), decoded.Len())
	for i, want := range values {
		require.Equal(t, want, decoded.At(i))
	}
}
