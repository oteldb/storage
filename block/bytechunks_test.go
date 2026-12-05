package block

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
)

func TestByteGranuleLimit(t *testing.T) {
	t.Parallel()
	for _, codec := range []chunk.Codec{chunk.CodecDict, chunk.CodecBytesRaw} {
		t.Run(codec.String(), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			w := NewStreamWriterTo(ctx, be, "byte-limit", WithSizingStats(), WithGranuleSize(8))
			defer w.Abort()

			require.NoError(t, w.AddColumn(Column{Name: "body", Kind: KindBytes, Codec: codec, Block: true}))
			require.NoError(t, w.BoundByteGranules(0, 10))
			values := [][]byte{
				[]byte("aaa"), []byte("bbb"), []byte("0123456789012345"),
				[]byte("c"), []byte("dd"), []byte("long"), []byte("xyz!"),
			}
			require.NoError(t, w.AppendBytes(0, values))
			require.NoError(t, WriteStreamPart(ctx, be, "byte-limit", w))

			p, err := OpenPart(ctx, be, "byte-limit")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, p.Close()) })
			require.Equal(t, manifestVersionByteChunks, p.Manifest().Version)
			d, err := p.OpenColumnScan(ctx, "body", 0)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, d.Close()) })
			require.Equal(t, 4, d.NumBlocks())
			for i, wantSpan := range [][2]int{{0, 2}, {2, 3}, {3, 6}, {6, 7}} {
				lo, hi := d.BlockSpan(i)
				require.Equal(t, wantSpan, [2]int{lo, hi})
				g, err := d.DecodeBytesBlock(i)
				require.NoError(t, err)
				c := g.Column()
				for row := lo; row < hi; row++ {
					require.Equal(t, values[row], c.At(row-lo))
				}
			}
			col, err := p.Column(ctx, "body")
			require.NoError(t, err)
			scattered, err := col.DecodeByteRowGroups([]int{1, 3}, 2)
			require.NoError(t, err)
			for _, i := range []int{2, 3, 6} {
				require.Equal(t, values[i], scattered.At(i))
			}
			whole, err := col.Bytes()
			require.NoError(t, err)
			for i, value := range values {
				require.Equal(t, value, whole.At(i))
			}
		})
	}
}
