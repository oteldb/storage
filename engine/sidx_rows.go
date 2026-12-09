package engine

import (
	"context"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/signal"
)

const (
	sidxPackedRowsVersion byte = 3
	sidxPageDirWidth           = 8
	sidxMaxExceptions          = 16
	sidxMaxPackedPage          = sparseIndexPageEntries*sidxEntryW + 2
)

const (
	sidxRowSingleton byte = iota
	sidxRowConstant
	sidxRowExceptions
	sidxRowPacked
)

// sidxRowLayout retains only the directory of a mixed-run index.
type sidxRowLayout struct {
	dir        []byte
	payloadLen int
}

func (l sidxRowLayout) enabled() bool { return len(l.dir) != 0 }

func sidxPageCount(n int) int { return (n-1)/sparseIndexPageEntries + 1 }

type sidxRowPage struct {
	mode  byte
	width int
	bytes int
	rows  uint32
}

func priceSidxRowPage(runs []chunk.U128Run) sidxRowPage {
	var out sidxRowPage
	first := runs[0].Count
	same, prev, exceptions, exceptionBytes := true, -1, 0, 0
	for i, r := range runs {
		out.rows += uint32(r.Count)
		same = same && r.Count == first
		if r.Count > 1 {
			exceptions++
			exceptionBytes += sidxUvarintLen(uint32(i-prev)) + sidxUvarintLen(uint32(r.Count-1))
			prev = i
		}
	}
	out.bytes = 1
	switch {
	case exceptions == 0:
	case same:
		out.mode = sidxRowConstant
		out.bytes += sidxUvarintLen(uint32(first))
	case exceptions <= sidxMaxExceptions:
		out.mode = sidxRowExceptions
		out.bytes += exceptionBytes
	default:
		out.mode = sidxRowPacked
		out.width = bits.Len32(out.rows - 1)
		out.bytes += 1 + (out.width*len(runs)+7)/8
	}
	out.bytes += len(runs) * sidxIDBytes
	return out
}

func sidxUvarintLen(n uint32) int { return max(1, (bits.Len32(n)+6)/7) }

func planSidxRows(runs []chunk.U128Run, rows int) sidxRowLayout {
	if len(runs) == 0 || len(runs) == rows || uint64(rows) > math.MaxUint32 {
		return sidxRowLayout{}
	}
	pages := sidxPageCount(len(runs))
	layout := sidxRowLayout{dir: make([]byte, 0, pages*sidxPageDirWidth)}
	var row uint32
	var offset uint64
	for start := 0; start < len(runs); start += sparseIndexPageEntries {
		end := min(start+sparseIndexPageEntries, len(runs))
		price := priceSidxRowPage(runs[start:end])
		layout.dir = binary.BigEndian.AppendUint32(layout.dir, uint32(offset))
		layout.dir = binary.BigEndian.AppendUint32(layout.dir, row)
		offset += uint64(price.bytes)
		row += price.rows
		if offset > math.MaxUint32 || offset > uint64(maxInt) {
			return sidxRowLayout{}
		}
	}
	if offset+uint64(len(layout.dir)) >= uint64(len(runs))*sidxEntryW {
		return sidxRowLayout{}
	}
	layout.payloadLen = int(offset)
	return layout
}

func appendSidxRowPage(dst []byte, runs []chunk.U128Run) []byte {
	p := priceSidxRowPage(runs)
	for _, r := range runs {
		dst = binary.BigEndian.AppendUint64(dst, r.Value.Hi)
		dst = binary.BigEndian.AppendUint64(dst, r.Value.Lo)
	}
	dst = append(dst, p.mode)
	switch p.mode {
	case sidxRowConstant:
		dst = binary.AppendUvarint(dst, uint64(runs[0].Count))
	case sidxRowExceptions:
		prev := -1
		for i, r := range runs {
			if r.Count > 1 {
				dst = binary.AppendUvarint(dst, uint64(i-prev))
				dst = binary.AppendUvarint(dst, uint64(r.Count-1))
				prev = i
			}
		}
	case sidxRowPacked:
		dst = append(dst, byte(p.width))
		var acc uint64
		var used, start int
		for _, r := range runs {
			acc |= uint64(start) << used
			used += p.width
			for used >= 8 {
				dst = append(dst, byte(acc))
				acc >>= 8
				used -= 8
			}
			start += r.Count
		}
		if used != 0 {
			dst = append(dst, byte(acc))
		}
	}
	return dst
}

func (p *partStreamWriter) writeSidxRows(ctx context.Context, header []byte) ([4]byte, error) {
	pages := sidxPageCount(len(p.runs))
	return sidecar.WriteWithCRC(ctx, p.e.cfg.Backend, sidxKey(p.prefix), header,
		2*pages, sidxMaxPackedPage, func(dst []byte, i int) []byte {
			if i < pages {
				off := i * sidxPageDirWidth
				return append(dst, p.sidxRows.dir[off:off+sidxPageDirWidth]...)
			}
			start := (i - pages) * sparseIndexPageEntries
			return appendSidxRowPage(dst, p.runs[start:min(start+sparseIndexPageEntries, len(p.runs))])
		})
}

func (l sidxRowLayout) bounds(page, total int) (start, end, row, endRow int) {
	off := page * sidxPageDirWidth
	start = int(binary.BigEndian.Uint32(l.dir[off:]))
	row = int(binary.BigEndian.Uint32(l.dir[off+4:]))
	end, endRow = l.payloadLen, total
	if off+sidxPageDirWidth < len(l.dir) {
		end = int(binary.BigEndian.Uint32(l.dir[off+8:]))
		endRow = int(binary.BigEndian.Uint32(l.dir[off+12:]))
	}
	return start, end, row, endRow
}

func readSidxRowLayout(ents []byte, n, rows int) (sidxRowLayout, error) {
	if n == 0 || n >= rows || uint64(rows) > math.MaxUint32 {
		return sidxRowLayout{}, errors.Wrap(errSidxCorrupt, "invalid packed row counts")
	}
	dirLen := sidxPageCount(n) * sidxPageDirWidth
	if len(ents) <= dirLen || uint64(len(ents)-dirLen) > math.MaxUint32 || n > (len(ents)-dirLen)/sidxIDBytes {
		return sidxRowLayout{}, errors.Wrap(errSidxCorrupt, "invalid packed directory size")
	}
	return sidxRowLayout{dir: ents[:dirLen], payloadLen: len(ents) - dirLen}, nil
}

func (l sidxRowLayout) validate(ents []byte, n, total int) (int, bool) {
	var maxRows int
	var previous signal.SeriesID
	for j := range sidxPageCount(n) {
		start, end, row, endRow := l.bounds(j, total)
		count := min(sparseIndexPageEntries, n-j*sparseIndexPageEntries)
		if (j == 0 && (start != 0 || row != 0)) ||
			start < 0 || end <= start || end > l.payloadLen || end-start < count*sidxIDBytes+1 ||
			row < 0 || endRow-row < count || endRow > total {
			return 0, false
		}
		page := ents[len(l.dir)+start : len(l.dir)+end]
		for k := range count {
			id := sidxIDAt(page, k, sidxIDBytes)
			if (j != 0 || k != 0) && previous.Compare(id) >= 0 {
				return 0, false
			}
			previous = id
		}
		largest, ok := validateSidxRowPage(page[count*sidxIDBytes:], count, endRow-row)
		if !ok {
			return 0, false
		}
		maxRows = max(maxRows, largest)
	}
	return maxRows, true
}

func validateSidxRowPage(data []byte, count, rows int) (int, bool) {
	payload := data[1:]
	switch data[0] {
	case sidxRowSingleton:
		return 1, len(payload) == 0 && rows == count
	case sidxRowConstant:
		n, used := binary.Uvarint(payload)
		return int(n), used > 0 && used == len(payload) && n > 1 && uint64(rows/count) == n && rows%count == 0
	case sidxRowExceptions:
		return validateSidxExceptions(payload, count, rows)
	case sidxRowPacked:
		if len(payload) == 0 || int(payload[0]) != bits.Len32(uint32(rows-1)) {
			return 0, false
		}
		return validateSidxPacked(payload[1:], int(payload[0]), count, rows)
	default:
		return 0, false
	}
}

func validateSidxExceptions(payload []byte, count, rows int) (int, bool) {
	remaining, last, largest := rows-count, -1, 1
	for seen := 0; len(payload) > 0; seen++ {
		step, n := binary.Uvarint(payload)
		if n <= 0 || step == 0 || step >= uint64(count-last) || seen == sidxMaxExceptions {
			return 0, false
		}
		excess, m := binary.Uvarint(payload[n:])
		if m <= 0 || excess == 0 || excess > uint64(remaining) {
			return 0, false
		}
		last += int(step)
		remaining -= int(excess)
		largest = max(largest, 1+int(excess))
		payload = payload[n+m:]
	}
	return largest, remaining == 0 && largest > 1
}

func validateSidxPacked(payload []byte, width, count, rows int) (int, bool) {
	if width == 0 || len(payload) != (count*width+7)/8 || sidxPackedAt(payload, 0, width) != 0 {
		return 0, false
	}
	prev, largest := 0, 0
	for i := 1; i < count; i++ {
		offset := sidxPackedAt(payload, i, width)
		if offset <= prev || offset >= rows {
			return 0, false
		}
		largest = max(largest, offset-prev)
		prev = offset
	}
	return max(largest, rows-prev), true
}

func sidxPackedAt(data []byte, ordinal, width int) int {
	bit := ordinal * width
	rest := data[bit/8:]
	var value uint64
	if len(rest) >= 8 {
		value = binary.LittleEndian.Uint64(rest)
	} else {
		var scratch [8]byte
		copy(scratch[:], rest)
		value = binary.LittleEndian.Uint64(scratch[:])
	}
	return int((value >> (bit % 8)) & ((uint64(1) << width) - 1))
}

func sidxRowPageRange(data []byte, i, count, row, endRow int) rowRange {
	payload := data[1:]
	switch data[0] {
	case sidxRowConstant:
		n, _ := binary.Uvarint(payload)
		start := row + i*int(n)
		return rowRange{start: start, end: start + int(n)}
	case sidxRowExceptions:
		return sidxExceptionRange(payload, i, row)
	case sidxRowPacked:
		width := int(payload[0])
		lo := row + sidxPackedAt(payload[1:], i, width)
		if i+1 < count {
			endRow = row + sidxPackedAt(payload[1:], i+1, width)
		}
		return rowRange{start: lo, end: endRow}
	default:
		return rowRange{start: row + i, end: row + i + 1}
	}
}

func sidxExceptionRange(payload []byte, i, row int) rowRange {
	ordinal, count := -1, 1
	for len(payload) > 0 {
		gap, n := binary.Uvarint(payload)
		ordinal += int(gap)
		if ordinal > i {
			break
		}
		excess, m := binary.Uvarint(payload[n:])
		payload = payload[n+m:]
		if ordinal == i {
			count += int(excess)
			break
		}
		row += int(excess)
	}
	return rowRange{start: row + i, end: row + i + count}
}

func (p *pagedIndex) lookupSidxRows(ctx context.Context, id signal.SeriesID, cursor *sidxPositionCursor) (int, rowRange, bool, error) {
	first := p.pageStart(id, sparseIndexPageEntries)
	if first < 0 {
		return 0, rowRange{}, false, nil
	}
	start, end, row, endRow := p.packedRows.bounds(first/sparseIndexPageEntries, p.total)
	count := min(sparseIndexPageEntries, p.n-first)
	page, err := p.readSidxRowsPage(ctx, first, start, end, cursor)
	if err != nil {
		return 0, rowRange{}, false, err
	}
	ids := page[:count*sidxIDBytes]
	local := pagedIndex{n: count, singletons: true}
	i, ok := local.search(ids, id)
	if !ok {
		return 0, rowRange{}, false, nil
	}
	data := page[len(ids):]
	rows := endRow - row
	if !validSidxPageShape(data, count, rows) {
		return 0, rowRange{}, false, errors.Wrap(errSidxCorrupt, "invalid packed page")
	}
	r := sidxRowPageRange(data, i, count, row, endRow)
	if r.start < row || r.end > endRow || r.end <= r.start {
		return 0, rowRange{}, false, errors.Wrap(errSidxCorrupt, "invalid packed page range")
	}
	return first + i, r, true, nil
}

func (p *pagedIndex) readSidxRowsPage(ctx context.Context, first, start, end int, cursor *sidxPositionCursor) ([]byte, error) {
	if cursor != nil && cursor.index == p && cursor.start == first {
		return cursor.data, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	offset := p.offset + int64(len(p.packedRows.dir)) + int64(start)
	page, err := backend.ReadPageView(ctx, p.be, p.key, offset, int64(end-start))
	if err != nil {
		return nil, err
	}
	if len(page) != end-start {
		return nil, errors.Wrap(errSidxCorrupt, "short packed page")
	}
	if cursor != nil {
		cursor.index, cursor.start, cursor.data = p, first, page
	}
	return page, nil
}

func validSidxPageShape(data []byte, count, rows int) bool {
	if data[0] == sidxRowPacked {
		if len(data) < 2 || int(data[1]) != bits.Len32(uint32(rows-1)) {
			return false
		}
		return len(data)-2 == (int(data[1])*count+7)/8
	}
	_, valid := validateSidxRowPage(data, count, rows)
	return valid
}
