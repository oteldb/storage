package recordengine

import (
	"context"
	"encoding/binary"
	"hash/crc32"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/query/fetch"
)

func (p *fetchPlan) readBloomPages(
	ctx context.Context, part *part, column Column, tests []fetch.Condition,
	dirSize, columnWorkspace int64, dst []rowRange,
) []rowRange {
	work := dirSize + bloomPageBytes + granuleBloomDecodeSpace
	if !p.memory.hasRoom(fetchAdd(columnWorkspace, work)) || p.memory.reserve(work) != nil {
		return dst
	}
	defer p.memory.release(work)
	dir, err := backend.ReadViewAt(ctx, part.be, bloomDirectoryKey(part.prefix, column.Name), 0, dirSize)
	if err != nil || int64(len(dir)) != dirSize || !validBloomDirectory(dir, part.reader.RowCount()) {
		return dst
	}

	key := bloomPagesKey(part.prefix, column.Name)
	lo, hi := p.bloomRowsInWindow(ctx, part)
	dir = dir[len(bloomDirectoryTag) : len(dir)-4]
	for len(dir) != 0 && len(dst) < cap(dst) {
		first, end, size, offset := decodeBloomPageEntry(dir)
		dir = dir[bloomDirectoryEntry:]
		if end <= lo || hi <= first {
			continue
		}
		page, err := backend.ReadViewAt(ctx, part.be, key, offset, size)
		if err != nil || int64(len(page)) != size {
			continue
		}
		dst = appendBloomRejectsInRange(dst, page, first, end, column.Bloom, tests)
	}
	return dst
}

func (p *fetchPlan) bloomRowsInWindow(ctx context.Context, part *part) (int, int) {
	rows := part.reader.RowCount()
	size := part.reader.Manifest().GranuleSize
	gran := part.granuleTimes(ctx)
	if size <= 0 || rows <= 0 || len(gran) != 1+(rows-1)/size {
		return 0, rows
	}
	lo, hi := rows, 0
	for i := range gran {
		if granuleInWindow(gran, i, p.start, p.end) {
			lo = min(lo, i*size)
			hi = max(hi, min(rows, (i+1)*size))
		}
	}
	return lo, hi
}

func decodeBloomPageEntry(b []byte) (first, end int, size, offset int64) {
	return int(binary.LittleEndian.Uint32(b)), int(binary.LittleEndian.Uint32(b[4:])),
		int64(binary.LittleEndian.Uint32(b[8:])), int64(binary.LittleEndian.Uint64(b[12:]))
}

func validBloomDirectory(dir []byte, rows int) bool {
	const overhead = len(bloomDirectoryTag) + 4
	if len(dir) < overhead+bloomDirectoryEntry || len(dir) > bloomDirectoryBytes ||
		(len(dir)-overhead)%bloomDirectoryEntry != 0 || string(dir[:len(bloomDirectoryTag)]) != bloomDirectoryTag {
		return false
	}
	body := dir[:len(dir)-4]
	if crc32.Checksum(body, granuleBloomChecksum) != binary.LittleEndian.Uint32(dir[len(body):]) {
		return false
	}
	last := 0
	var next int64
	for b := body[len(bloomDirectoryTag):]; len(b) != 0; b = b[bloomDirectoryEntry:] {
		first, end, size, offset := decodeBloomPageEntry(b)
		if first != last || end <= first || end > rows || offset != next ||
			size < granuleBloomHeader+granuleBloomCRC || size > bloomPageBytes {
			return false
		}
		last, next = end, offset+size
	}
	return true
}
