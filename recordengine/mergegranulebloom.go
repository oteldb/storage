package recordengine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"sort"

	"github.com/oteldb/storage/backend"
)

const mergeBloomReadWorkspace = bloomDirectoryBytes + bloomPageBytes

// mergeGranuleBlooms maps the newest contiguous run of output rows back to its source.
// Only that run can cover an entire granule after a change of source or row order.
type mergeGranuleBlooms struct {
	ctx    context.Context //nolint:containedctx // owned by the output writer for one merge.
	column string
	source *part
	input  int
	begin  int
	end    int
	sealed int
	reader mergeBloomPage
}

func (m *mergeGranuleBlooms) append(source *part, row, count int) {
	if source != m.source || row != m.input+m.end-m.begin {
		m.source, m.input, m.begin = source, row, m.end
	}
	m.end += count
}

func (m *mergeGranuleBlooms) take(rows int) []byte {
	start := m.sealed
	m.sealed += rows
	if m.source == nil || start < m.begin || m.sealed > m.end {
		return nil
	}
	lo := m.input + start - m.begin
	return m.reader.find(m.ctx, m.source, m.column, lo, lo+rows)
}

type mergeBloomPage struct {
	source    *part
	dir, page []byte
	pageIndex int
	pageRow   int
	pagePos   int
}

func (r *mergeBloomPage) find(ctx context.Context, source *part, column string, lo, hi int) []byte {
	if r.source != source {
		r.open(ctx, source, column)
	}
	count := len(r.dir) / bloomDirectoryEntry
	i := sort.Search(count, func(i int) bool {
		_, end, _, _ := decodeBloomPageEntry(r.dir[i*bloomDirectoryEntry:])
		return end > lo
	})
	if i == count {
		return nil
	}
	first, end, size, off := decodeBloomPageEntry(r.dir[i*bloomDirectoryEntry:])
	if hi > end {
		return nil
	}
	if r.pageIndex != i {
		r.pageIndex = i
		r.pageRow, r.pagePos = first, granuleBloomHeader
		if r.page == nil {
			r.page = make([]byte, 0, bloomPageBytes)
		}
		var err error
		r.page, err = backend.ReadAtAppend(ctx, source.be, r.page[:0], bloomPagesKey(source.prefix, column), off, size)
		if err != nil || int64(len(r.page)) != size || !validGranuleBloomBlock(r.page) {
			r.page = r.page[:0]
		}
	}
	if len(r.page) == 0 {
		return nil
	}
	if lo < r.pageRow {
		r.pageRow, r.pagePos = first, granuleBloomHeader
	}
	stop := len(r.page) - granuleBloomCRC
	for r.pagePos < stop && r.pageRow <= lo {
		data := r.page[r.pagePos:stop]
		rows, filter, rest, ok := readGranuleBloomEntry(data, end-r.pageRow)
		if !ok {
			return nil
		}
		next := r.pageRow + rows
		if r.pageRow == lo && next == hi {
			return filter
		}
		if next > lo {
			return nil
		}
		r.pageRow, r.pagePos = next, stop-len(rest)
	}
	return nil
}

func (r *mergeBloomPage) open(ctx context.Context, source *part, column string) {
	r.source, r.pageIndex = source, -1
	r.dir = r.dir[:0]
	key := bloomDirectoryKey(source.prefix, column)
	size, known, err := backend.NativeSizeOf(ctx, source.be, key)
	if err != nil || !known || size <= 0 || size > bloomDirectoryBytes {
		return
	}
	if r.dir == nil {
		r.dir = make([]byte, 0, bloomDirectoryBytes)
	}
	dir, err := backend.ReadAtAppend(ctx, source.be, r.dir, key, 0, size)
	if err != nil || int64(len(dir)) != size || !validBloomDirectory(dir, source.reader.RowCount()) {
		return
	}
	// Keep the allocation's base across source changes.
	n := copy(dir, dir[len(bloomDirectoryTag):len(dir)-granuleBloomCRC])
	r.dir = dir[:n]
}

func validGranuleBloomBlock(data []byte) bool {
	if len(data) < granuleBloomHeader+granuleBloomCRC || data[0] != granuleBloomVersion ||
		uint64(binary.LittleEndian.Uint32(data[1:])) != uint64(len(data)) {
		return false
	}
	body := data[:len(data)-granuleBloomCRC]
	return crc32.Checksum(body, granuleBloomChecksum) == binary.LittleEndian.Uint32(data[len(body):])
}

func readGranuleBloomEntry(body []byte, remaining int) (rows int, filter, rest []byte, ok bool) {
	n, width := binary.Uvarint(body)
	if width <= 0 || len(body)-width < 4 || n == 0 || n > uint64(remaining) {
		return 0, nil, nil, false
	}
	size := binary.LittleEndian.Uint32(body[width:])
	body = body[width+4:]
	if uint64(size) > uint64(len(body)) || size > granuleBloomDecodeSpace {
		return 0, nil, nil, false
	}
	return int(n), body[:size], body[size:], true
}
