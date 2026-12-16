package engine

import (
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestPackedSidxRows(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"singleton", "constant", "exceptions", "packed"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runs := make([]chunk.U128Run, sparseIndexPageEntries)
			var rows int
			for i := range runs {
				n := 1
				switch name {
				case "constant":
					n = 19
				case "exceptions":
					if i%64 == 63 {
						n = 250
					}
				case "packed":
					n += i % 127
				}
				runs[i] = chunk.U128Run{Value: chunk.U128{Lo: uint64(i + 1)}, Count: n}
				rows += n
			}
			page := appendSidxRowPage(nil, runs)
			data := page[len(runs)*sidxIDBytes:]
			largest, ok := validateSidxRowPage(data, len(runs), rows)
			require.True(t, ok)
			want := 0
			for i, r := range runs {
				require.Equal(t, rowRange{start: want, end: want + r.Count}, sidxRowPageRange(data, i, len(runs), 0, rows))
				require.GreaterOrEqual(t, largest, r.Count)
				want += r.Count
			}
		})
	}
}

func TestPackedSidxPart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	cfg := Config{Backend: files, Prefix: "packed", DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true}
	e := newCanonicalTestEngine(cfg)
	const n = 2*indexPageEntries + 13
	series := sparseChunkFixture(n)
	// Exercise singleton pages, uniform runs and a page with only a few exceptions, plus a short tail.
	rows := func(i int) int {
		switch {
		case i < sparseIndexPageEntries:
			return 1
		case i < 2*sparseIndexPageEntries:
			return 3
		case i%64 == 3:
			return 2
		default:
			return 1
		}
	}
	for i, s := range series {
		for j := range rows(i) {
			ok, err := e.Append(s, int64(j+1), float64(i))
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	require.True(t, e.parts[0].reader.Manifest().RequiresPackedSeriesRows())
	require.NoError(t, e.Close(ctx))

	e = newCanonicalTestEngine(cfg)
	require.NoError(t, e.LoadParts(ctx))
	t.Cleanup(func() { require.NoError(t, e.Close(ctx)) })
	require.Len(t, e.parts, 1)
	idx := e.parts[0].index
	require.True(t, idx.paged.packedRows.enabled())
	require.NotEmpty(t, idx.paged.fences)
	var row int
	for i, s := range series {
		id := s.Hash()
		position, got, ok, err := idx.paged.lookupPosition(ctx, id, indexPageEntries)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, i, position)
		require.Equal(t, rowRange{start: row, end: row + rows(i)}, got)
		row += rows(i)
	}

	src, err := idx.idSource(ctx)
	require.NoError(t, err)
	require.Equal(t, series[n-1].Hash(), src.At(n-1))
	require.Equal(t, rowRange{start: row - rows(n-1), end: row}, src.RangeAt(n-1))
	gotParts := 0
	require.NoError(t, idx.forEachRange(ctx, func(id signal.SeriesID, r rowRange) {
		require.Equal(t, series[gotParts].Hash(), id)
		require.Equal(t, rows(gotParts), r.end-r.start)
		gotParts++
	}))
	require.Equal(t, n, gotParts)

	target := series[2*sparseIndexPageEntries+3]
	it, err := e.Fetch(ctx, fetch.Request{Start: 1, End: 3, Matchers: []fetch.Matcher{{
		Name:  []byte("host"),
		Match: func(v signal.Value) bool { return v.Equal(target.Attributes[0].Value) },
	}}})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []int64{1, 2}, batches[0].Timestamps)
}

func FuzzPackedSidxRows(f *testing.F) {
	const n = 89
	runs := make([]chunk.U128Run, n)
	for i := range runs {
		runs[i] = chunk.U128Run{Value: chunk.U128{Lo: uint64(i + 1)}, Count: i%7 + 1}
	}
	var row int
	for _, r := range runs {
		row += r.Count
	}
	l := planSidxRows(runs, row)
	if l.enabled() {
		f.Add(appendSidxRowPage(append([]byte(nil), l.dir...), runs), n, row)
	}
	for i := range runs {
		runs[i].Count = 1
	}
	runs[12].Count = 2
	l = planSidxRows(runs, n+1)
	f.Add(appendSidxRowPage(append([]byte(nil), l.dir...), runs), n, n+1)
	f.Fuzz(func(t *testing.T, data []byte, n, rows int) {
		if n <= 0 || rows < n || len(data) > 32768 {
			t.Skip()
		}
		payload := binary.BigEndian.AppendUint32(nil, sidxMagic)
		payload = append(payload, sidxPackedRowsVersion)
		payload = binary.AppendUvarint(payload, uint64(n))
		payload = binary.AppendUvarint(payload, uint64(rows))
		payload = append(payload, data...)
		payload = binary.BigEndian.AppendUint32(payload, crc32.Checksum(payload, sidxCRC))
		ents, n, total, err := parseSeriesIndex(payload, true)
		if err != nil {
			return
		}
		layout, err := readSidxRowLayout(ents, n, total)
		require.NoError(t, err)
		_, valid := layout.validate(ents, n, total)
		if !valid {
			return
		}
		p := &pagedIndex{n: n, total: total, packedRows: layout}
		start := 0
		for i := range n {
			rows := p.rangeAt(ents, i)
			require.Equal(t, start, rows.start)
			require.Greater(t, rows.end, rows.start)
			start = rows.end
		}
		require.Equal(t, total, start)
	})
}
