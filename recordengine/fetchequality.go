package recordengine

import (
	"bytes"
	"context"
	"slices"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func (p *fetchPlan) fixedEqualityColumn(part *part) (block.ColumnDesc, bool) {
	if len(p.conds) != 1 {
		return block.ColumnDesc{}, false
	}
	cond := &p.conds[0]
	if cond.Equal == nil || cond.Equal.Name != cond.Column || len(cond.Equal.Value) != 16 {
		return block.ColumnDesc{}, false
	}
	ref, ok := part.schema.ref(cond.Column)
	if !ok || ref.kind != KindBytes {
		return block.ColumnDesc{}, false
	}
	desc, ok := part.reader.ColumnDescByName(cond.Column)
	return desc, ok && desc.Codec == chunk.CodecBytesRaw && !desc.SharedDict
}

// readFixedEqualityPart scans one framed ID column. The cursor keeps one window and the hit list
// grows with matches. Timestamps and other columns are read only for hit granules.
func (p *fetchPlan) readFixedEqualityPart(
	ctx context.Context, part *part, reserve func(int64) error,
) (bool, error) {
	desc, ok := p.fixedEqualityColumn(part)
	if !ok {
		return false, nil
	}
	cond := &p.conds[0]

	d, closeDecoder, err := openFetchDecoder(ctx, part, p.memory, desc, 1<<20)
	if err != nil || d == nil {
		return false, err
	}
	err = p.scanFixedEquality(ctx, part, d, cond, reserve)
	closeDecoder()
	if err != nil || len(p.hits) == 0 {
		return true, err
	}

	if err := p.reserveHitProjection(reserve); err != nil {
		return true, err
	}
	ts, err := p.projectHitInts(ctx, part, colTs, nil, reserve)
	if err != nil {
		return true, err
	}
	ts = p.trimEqualityWindow(ts)
	if len(ts) == 0 {
		return true, nil
	}
	lz := &lazyCols{
		schema: part.schema, ts: ts,
		ints:    make([][]int64, part.schema.numInts()),
		bytes:   make([]*chunk.DictColumn, part.schema.numBytes()),
		rawBlob: make([]rawBytesCol, part.schema.numBytes()),
	}
	if err := p.projectHitColumns(ctx, part, lz, nil, []byte(cond.Equal.Value), reserve); err != nil {
		return true, err
	}
	return true, p.gatherProjectedHits(lz)
}

func (p *fetchPlan) scanFixedEquality(
	ctx context.Context, part *part, d *block.Decoder, cond *fetch.Condition, reserve func(int64) error,
) error {
	rejects, held := p.granuleBloomRejects(ctx, part, 0)
	defer p.memory.release(held)
	slices.SortFunc(p.matched, func(a, b streamRange) int { return a.start - b.start })
	scan := fixedEqualityScan{
		d: d, times: part.granuleTimes(ctx), last: -1, needle: [16]byte([]byte(cond.Equal.Value)),
		rowsPerMark: part.reader.Manifest().GranuleSize,
		rejects:     rejects,
	}
	for _, sr := range p.matched {
		firstHit := len(p.hits)
		if err := p.scanEqualityStream(ctx, &scan, sr.rowRange, cond, reserve); err != nil {
			return err
		}
		if len(p.hits) > firstHit {
			p.hitRuns = append(p.hitRuns, hitRun{id: sr.id, lo: firstHit, hi: len(p.hits)})
		}
	}
	return nil
}

func (p *fetchPlan) scanEqualityStream(
	ctx context.Context, scan *fixedEqualityScan, rows rowRange, cond *fetch.Condition, reserve func(int64) error,
) error {
	for row := rows.start; row < rows.end; {
		blk, err := scan.d.BlockForRow(row)
		if err != nil {
			return err
		}
		base, next := scan.d.BlockSpan(blk)
		end := min(next, rows.end)
		if !granuleRowsInWindow(scan.times, scan.rowsPerMark, row, end, p.start, p.end) {
			row = next
			continue
		}
		if scan.bloomRejects(row, end) {
			p.granuleBloomRowsSkipped += int64(end - row)
			row = next
			continue
		}
		if err := scan.load(ctx, blk); err != nil {
			return err
		}
		for ; row < end; row++ {
			value := scan.equalValue(row - base)
			if value == nil || !cond.Match(signal.StringValue(value)) {
				continue
			}
			if err := p.appendEqualityHit(row, reserve); err != nil {
				return err
			}
		}
	}
	return nil
}

// fixedEqualityScan retains at most one granule view, including across a stream boundary.
type fixedEqualityScan struct {
	d           *block.Decoder
	times       []block.Granule
	rowsPerMark int
	rejects     []rowRange
	last        int
	width       int
	blob        []byte
	cells       chunk.DictColumn
	needle      [16]byte
}

func (s *fixedEqualityScan) bloomRejects(lo, hi int) bool {
	for len(s.rejects) > 0 && s.rejects[0].end <= lo {
		s.rejects = s.rejects[1:]
	}
	return len(s.rejects) > 0 && s.rejects[0].start <= lo && hi <= s.rejects[0].end
}

func (s *fixedEqualityScan) load(ctx context.Context, blk int) error {
	if blk == s.last {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	blob, width, err := s.d.DecodeFixedBytesBlock(blk)
	if err != nil {
		return err
	}
	s.cells = chunk.DictColumn{}
	if width == 0 {
		granule, err := s.d.DecodeBytesBlock(blk)
		if err != nil {
			return err
		}
		s.cells = granule.Column()
	}
	s.last, s.width, s.blob = blk, width, blob
	return nil
}

func (s *fixedEqualityScan) equalValue(cell int) []byte {
	switch s.width {
	case len(s.needle):
		value := s.blob[cell*len(s.needle):][:len(s.needle)]
		if [16]byte(value) == s.needle {
			return value
		}
	case 0:
		value := s.cells.At(cell)
		if bytes.Equal(value, s.needle[:]) {
			return value
		}
	}
	return nil
}

func (p *fetchPlan) appendEqualityHit(row int, reserve func(int64) error) error {
	if len(p.hits) == cap(p.hits) {
		next := max(64, fetchMul(int64(cap(p.hits)), 2))
		// Keep prior allocations charged until this part is finished.
		if err := reserve(fetchMul(next, 8)); err != nil {
			return err
		}
		grown := make([]int, len(p.hits), int(next))
		copy(grown, p.hits)
		p.hits = grown
	}
	p.hits = append(p.hits, row)
	return nil
}

func (p *fetchPlan) trimEqualityWindow(ts []int64) []int64 {
	n, runs := 0, 0
	for _, run := range p.hitRuns {
		start := n
		for i := run.lo; i < run.hi; i++ {
			if ts[i] >= p.start && ts[i] <= p.end {
				ts[n], p.hits[n] = ts[i], p.hits[i]
				n++
			}
		}
		if start < n {
			p.hitRuns[runs] = hitRun{id: run.id, lo: start, hi: n}
			runs++
		}
	}
	p.hitRuns, p.hits = p.hitRuns[:runs], p.hits[:n]
	return ts[:n]
}
