package recordengine

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"slices"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/query/fetch"
)

const (
	granuleBloomMaxRejects  = 4096
	granuleBloomQuerySpace  = granuleBloomMaxRejects * 2 * 8
	granuleBloomDecodeSpace = 64 << 10
)

func (p *fetchPlan) granuleBloomPredicates(schema *Schema) map[int][]fetch.Condition {
	var predicates map[int][]fetch.Condition
	add := func(c fetch.Condition) {
		k, ok := filterByteColumn(schema, c.Column)
		if !ok {
			return
		}
		col := schema.byteColumn(k)
		if !supportsGranuleBloom(col) {
			return
		}
		_, physical := schema.ref(c.Column)
		if physical {
			if col.Bloom != BloomFullText || len(c.Tokens) == 0 {
				return
			}
		} else if c.Equal == nil && len(c.AnyEqual) == 0 {
			return
		}
		if predicates == nil {
			predicates = make(map[int][]fetch.Condition)
		}
		predicates[k] = append(predicates[k], c)
	}
	for _, c := range p.conds {
		add(c)
	}
	for _, hint := range p.bloomHints {
		add(fetch.Condition{Column: hint.Column, Tokens: hint.Tokens})
	}
	return predicates
}

func granuleBloomSize(ctx context.Context, b backend.Backend, key string) int64 {
	n, known, err := backend.NativeSizeOf(ctx, b, key)
	if err != nil {
		return 0
	}
	if known {
		return n
	}
	if !backend.RangesNatively(ctx, b, key) {
		return 0
	}
	header, err := backend.ReadAt(ctx, b, key, 0, granuleBloomHeader)
	if err != nil || len(header) != granuleBloomHeader || header[0] != granuleBloomVersion {
		return 0
	}
	return int64(binary.LittleEndian.Uint32(header[1:]))
}

func (p *fetchPlan) granuleBloomRejects(ctx context.Context, part *part, columnWorkspace int64) ([]rowRange, int64) {
	var rejects []rowRange
	var held int64
	for k, tests := range p.granuleBloomPredicates(part.schema) {
		col := part.schema.byteColumn(k)
		key, size, paged := bloomIndexObject(ctx, part, col)
		if size == 0 {
			continue
		}
		if rejects == nil {
			if err := p.memory.reserve(granuleBloomQuerySpace); err != nil {
				continue
			}
			held = granuleBloomQuerySpace
			rejects = make([]rowRange, 0, granuleBloomMaxRejects)
		}
		if paged {
			rejects = p.readBloomPages(ctx, part, col, tests, size, columnWorkspace, rejects)
		} else {
			rejects = p.readGranuleBloom(ctx, part, col, key, tests, size, columnWorkspace, rejects)
		}
	}
	if len(rejects) == 0 {
		p.memory.release(held)
		return nil, 0
	}
	slices.SortFunc(rejects, func(a, b rowRange) int { return cmp.Compare(a.start, b.start) })
	merged := rejects[:1]
	for _, span := range rejects[1:] {
		if last := &merged[len(merged)-1]; last.end >= span.start {
			last.end = max(last.end, span.end)
		} else {
			merged = append(merged, span)
		}
	}
	return merged, held
}

func bloomIndexObject(ctx context.Context, part *part, col Column) (key string, size int64, paged bool) {
	if col.Bloom == BloomFullText {
		if size, _, _ := backend.NativeSizeOf(ctx, part.be, bloomDirectoryKey(part.prefix, col.Name)); size > 0 && size <= bloomDirectoryBytes {
			return "", size, true
		}
	}
	key = granuleBloomColumnKey(part.prefix, col.Name, col.Bloom)
	size = granuleBloomSize(ctx, part.be, key)
	if size == 0 && col.Bloom == BloomAttrs {
		key = granuleBloomKey(part.prefix, col.Name)
		size = granuleBloomSize(ctx, part.be, key)
	}
	if size < granuleBloomHeader+granuleBloomCRC || size > granuleBloomMaxSize {
		return "", 0, false
	}
	return key, size, false
}

func (p *fetchPlan) readGranuleBloom(
	ctx context.Context, part *part, col Column, key string, tests []fetch.Condition, size, columnWorkspace int64, dst []rowRange,
) []rowRange {
	work := size + granuleBloomDecodeSpace
	if !p.memory.hasRoom(fetchAdd(columnWorkspace, work)) || p.memory.reserve(work) != nil {
		return dst
	}
	defer p.memory.release(work)
	data, err := backend.ReadViewAt(ctx, part.be, key, 0, size)
	if err != nil || int64(len(data)) != size {
		return dst
	}
	return appendBloomRejects(dst, data, part.reader.RowCount(), col.Bloom, tests)
}

func appendBloomRejects(dst []rowRange, data []byte, rows int, mode BloomMode, tests []fetch.Condition) []rowRange {
	return appendBloomRejectsInRange(dst, data, 0, rows, mode, tests)
}

func appendBloomRejectsInRange(dst []rowRange, data []byte, first, rows int, mode BloomMode, tests []fetch.Condition) []rowRange {
	if len(data) < granuleBloomHeader+granuleBloomCRC || data[0] != granuleBloomVersion ||
		uint64(binary.LittleEndian.Uint32(data[1:])) != uint64(len(data)) {
		return dst
	}
	body := data[:len(data)-granuleBloomCRC]
	if crc32.Checksum(body, granuleBloomChecksum) != binary.LittleEndian.Uint32(data[len(body):]) {
		return dst
	}
	body = body[granuleBloomHeader:]
	start := len(dst)
	pos := first
	for len(body) > 0 && len(dst) < cap(dst) {
		n, width := binary.Uvarint(body)
		if width <= 0 || len(body)-width < 4 || n == 0 || n > uint64(rows-pos) {
			return dst[:start]
		}
		size := binary.LittleEndian.Uint32(body[width:])
		body = body[width+4:]
		if uint64(size) > uint64(len(body)) || size > granuleBloomDecodeSpace {
			return dst[:start]
		}
		end := pos + int(n)
		matched, valid := matchGranuleBloom(body[:size], mode, tests)
		if !valid {
			return dst[:start]
		}
		if !matched {
			if len(dst) > start && dst[len(dst)-1].end == pos {
				dst[len(dst)-1].end = end
			} else {
				dst = append(dst, rowRange{start: pos, end: end})
			}
		}
		pos, body = end, body[size:]
	}
	return dst
}

func matchGranuleBloom(data []byte, mode BloomMode, tests []fetch.Condition) (matched, valid bool) {
	if len(data) == 0 {
		return true, true
	}
	f, n, err := bloom.Decode(data)
	if err != nil || n != len(data) {
		return true, false
	}
	for i := range tests {
		c := &tests[i]
		if mode == BloomFullText && !tokensMayMatch(f, c.Tokens) ||
			mode == BloomAttrs && !attributeBloomMayMatch(f, c) {
			return false, true
		}
	}
	return true, true
}
