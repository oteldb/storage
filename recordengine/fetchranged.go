package recordengine

import (
	"context"
	"slices"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/compress"
)

// A ranged scan keeps one granule per column and releases the cursors at the part boundary.
type rangedPartScan struct {
	part         *part
	cursors      partCursor
	marks        []block.Granule
	rows         int
	cells        []int64
	payloadBytes int64
	tsOpened     bool
}

func (p *fetchPlan) readRangedPart(
	ctx context.Context, part *part, reserve func(int64) error,
) (bool, error) {
	tsBytes, ok := rangedColumnBytes(ctx, part.reader, colTs)
	if !ok {
		return false, nil
	}
	payloadBytes, ok := p.rangedPayloadBytes(ctx, part)
	if !ok {
		return false, nil
	}
	if err := reserve(tsBytes); err != nil {
		return true, err
	}
	scan := rangedPartScan{
		part: part, marks: part.granuleTimes(ctx), rows: part.reader.Manifest().GranuleSize,
		cells: p.seedCells, payloadBytes: payloadBytes,
	}
	defer scan.cursors.close()
	if scan.rows <= 0 {
		scan.rows = mergeGranuleRows
	}
	if len(scan.cells) != len(p.sel.bytes) {
		scan.cells = make([]int64, len(p.sel.bytes))
	}
	// Older parts may list streams in a different order from their physical row ranges.
	slices.SortFunc(p.matched, func(a, b streamRange) int { return a.start - b.start })
	for _, sr := range p.matched {
		if err := p.readRangedStream(ctx, &scan, sr, reserve); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (p *fetchPlan) readRangedStream(
	ctx context.Context, scan *rangedPartScan, sr streamRange, reserve func(int64) error,
) error {
	var acc *recordCols
	for row := sr.start; row < sr.end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		granule := row / scan.rows
		next := row + min(sr.end-row, scan.rows-row%scan.rows, mergeGranuleRows)
		if !granuleInWindow(scan.marks, granule, p.start, p.end) {
			row = next
			continue
		}
		ts, err := scan.timestamps(ctx, row, next)
		if err != nil {
			return err
		}
		w := tsWindow(ts, rowRange{end: len(ts)}, p.start, p.end)
		base := row
		row += len(ts)
		if w.start == w.end {
			continue
		}
		if acc == nil {
			acc, err = p.rangedAccumulator(ctx, scan, sr, reserve)
			if err != nil {
				return err
			}
		}
		if err := p.appendRangedRows(&scan.cursors, acc, scan.cells, base+w.start, base+w.end); err != nil {
			return err
		}
	}
	return nil
}

func (s *rangedPartScan) timestamps(ctx context.Context, lo, hi int) ([]int64, error) {
	if !s.tsOpened {
		if err := s.cursors.ts.open(ctx, s.part.reader, colTs, 0); err != nil {
			return nil, err
		}
		s.tsOpened = true
	}
	return s.cursors.ts.from(lo, hi)
}

func (p *fetchPlan) rangedAccumulator(
	ctx context.Context, scan *rangedPartScan, sr streamRange, reserve func(int64) error,
) (*recordCols, error) {
	if scan.cursors.ints == nil {
		if err := reserve(scan.payloadBytes); err != nil {
			return nil, err
		}
		if err := p.openRangedPayload(ctx, scan.part, &scan.cursors); err != nil {
			return nil, err
		}
	}
	return p.accumulator(sr.id)
}

func (p *fetchPlan) rangedPayloadBytes(ctx context.Context, part *part) (int64, bool) {
	var size int64
	for k, selected := range p.sel.ints {
		if !selected {
			continue
		}
		n, ok := rangedColumnBytes(ctx, part.reader, part.schema.intColumn(k).Name)
		if !ok {
			return 0, false
		}
		size = fetchAdd(size, n)
	}
	for k, selected := range p.sel.bytes {
		if !selected {
			continue
		}
		n, ok := rangedColumnBytes(ctx, part.reader, part.schema.byteColumn(k).Name)
		if !ok {
			return 0, false
		}
		size = fetchAdd(size, n)
	}
	return size, true
}

func rangedColumnBytes(ctx context.Context, r *block.PartReader, name string) (int64, bool) {
	desc, ok := r.ColumnDescByName(name)
	if !ok || desc.MaxBlockRows > 0 {
		return 0, false
	}
	if desc.Const {
		if desc.Kind == block.KindInt64 {
			return int64(min(r.RowCount(), mergeGranuleRows)) * 8, true
		}
		return 0, true
	}
	steady, opening, ok := r.ScanBound(ctx, name, 0)
	if desc.Compress != compress.AlgorithmNone {
		opening = fetchAdd(opening, compress.DecodeWorkspace)
	}
	return fetchAdd(steady, opening), ok
}

func (p *fetchPlan) openRangedPayload(ctx context.Context, part *part, c *partCursor) error {
	c.ints = make([]intCursor, len(p.sel.ints))
	c.bytes = make([]byteCursor, len(p.sel.bytes))
	for k, selected := range p.sel.ints {
		if selected {
			if err := c.ints[k].open(ctx, part.reader, part.schema.intColumn(k).Name, 0); err != nil {
				return err
			}
		}
	}
	for k, selected := range p.sel.bytes {
		if selected {
			if err := c.bytes[k].open(ctx, part.reader, part.schema.byteColumn(k).Name, 0); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *fetchPlan) appendRangedRows(c *partCursor, acc *recordCols, cells []int64, lo, end int) error {
	for lo < end {
		hi, err := p.loadPayloadSpan(c, lo, end)
		if err != nil {
			return err
		}
		clear(cells)
		for k, selected := range p.sel.bytes {
			if selected {
				cells[k] = c.bytes[k].spanBytes(lo, hi)
			}
		}
		if err := p.prepareRows(acc, hi-lo, cells); err != nil {
			return err
		}
		acc.appendCursorSpan(c, lo, hi)
		lo = hi
	}
	return nil
}

func (p *fetchPlan) loadPayloadSpan(c *partCursor, lo, hi int) (int, error) {
	for k, selected := range p.sel.ints {
		if !selected {
			continue
		}
		if err := c.ints[k].ensure(lo); err != nil {
			return 0, err
		}
		hi = min(hi, c.ints[k].hi)
	}
	for k, selected := range p.sel.bytes {
		if !selected {
			continue
		}
		if err := c.bytes[k].ensure(lo); err != nil {
			return 0, err
		}
		hi = min(hi, c.bytes[k].hi)
	}
	return hi, nil
}

func (c *byteCursor) spanBytes(lo, hi int) int64 {
	if c.constant {
		return fetchMul(int64(hi-lo), int64(len(c.at(lo))))
	}
	var n int64
	for row := lo; row < hi; row++ {
		n = fetchAdd(n, int64(len(c.at(row))))
	}
	return n
}

func (acc *recordCols) appendCursorSpan(c *partCursor, lo, hi int) {
	ts := c.ts.slice(lo, hi)
	acc.ts = append(acc.ts, ts...)
	acc.noteTS(ts[0])
	acc.noteTS(ts[len(ts)-1])
	for k, selected := range acc.sel.ints {
		if selected {
			acc.ints[k] = append(acc.ints[k], c.ints[k].slice(lo, hi)...)
		}
	}
	for k, selected := range acc.sel.bytes {
		if !selected {
			continue
		}
		for row := lo; row < hi; row++ {
			acc.bytes[k].appendCell(c.bytes[k].at(row))
		}
	}
}
