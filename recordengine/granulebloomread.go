package recordengine

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/internal/obs"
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
			equality := supportsGranuleEquality(col) && (c.Equal != nil && c.Equal.Name == col.Name || len(c.AnyEqual) > 0)
			if !equality && (col.Bloom != BloomFullText || len(c.Tokens) == 0) {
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
	if started := p.timing.Start(); !started.IsZero() {
		defer p.timing.End(obs.FetchGranuleBloom, started)
	}
	var rejects []rowRange
	var held int64
	for k, tests := range p.granuleBloomPredicates(part.schema) {
		col := part.schema.byteColumn(k)
		if supportsGranuleEquality(col) && !p.shouldProbeGranuleEquality(ctx, part) {
			continue
		}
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

func (p *fetchPlan) shouldProbeGranuleEquality(ctx context.Context, part *part) bool {
	if p.start <= part.minTime && p.end >= part.maxTime {
		return true
	}
	marks := part.granuleTimes(ctx)
	if len(marks) == 0 {
		return true
	}
	// A time-clipped lookup can decode its remaining ID frames for less
	// than a walk of the Bloom pages. Pages can span gaps between streams.
	needed := max(32, (len(marks)+7)/8)
	for i := range marks {
		if granuleInWindow(marks, i, p.start, p.end) {
			needed--
			if needed == 0 {
				return true
			}
		}
	}
	return false
}

func bloomIndexObject(ctx context.Context, part *part, col Column) (key string, size int64, paged bool) {
	if col.Bloom == BloomFullText || supportsGranuleEquality(col) {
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
	if !validGranuleBloomBlock(data) {
		return dst
	}
	body := data[granuleBloomHeader : len(data)-granuleBloomCRC]
	start := len(dst)
	pos := first
	for len(body) > 0 && len(dst) < cap(dst) {
		n, filter, rest, ok := readGranuleBloomEntry(body, rows-pos)
		if !ok {
			return dst[:start]
		}
		end := pos + n
		matched, valid := matchGranuleBloom(filter, mode, tests)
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
		pos, body = end, rest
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
			mode == BloomAttrs && !attributeBloomMayMatch(f, c) ||
			mode == BloomEquality && !equalityBloomMayMatch(f, c) {
			return false, true
		}
	}
	return true, true
}
