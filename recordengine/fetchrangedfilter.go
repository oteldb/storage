package recordengine

import (
	"context"
	"slices"
	"time"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// A dictionary's IDs are at most 16 bits. One memo per byte predicate survives across
// granules that bind the same dictionary.
const rangedFilterMemoEntries = 1 << 16

type rangedFilterBounds struct {
	timestamps, filter, payload int64
	remaining                   colSel
}

func (p *fetchPlan) rangedFilterBounds(ctx context.Context, part *part) (rangedFilterBounds, bool) {
	ts, ok := rangedColumnBytes(ctx, part.reader, colTs)
	if !ok {
		return rangedFilterBounds{}, false
	}
	filter, ok := rangedSelectionBytes(ctx, part, p.condSel)
	if !ok {
		return rangedFilterBounds{}, false
	}
	remaining := p.remainingProjection()
	payload, ok := rangedSelectionBytes(ctx, part, remaining)
	if !ok {
		return rangedFilterBounds{}, false
	}

	// A fixed byte column or a record attribute can use a dictionary memo.
	for _, cond := range p.conds {
		if k, ok := filterByteColumn(part.schema, cond.Column); ok {
			desc, exists := part.reader.ColumnDescByName(part.schema.byteColumn(k).Name)
			if exists && !desc.Const {
				filter = fetchAdd(filter, rangedFilterMemoEntries)
			}
		}
	}
	return rangedFilterBounds{timestamps: ts, filter: filter, payload: payload, remaining: remaining}, true
}

func filterByteColumn(schema *Schema, name string) (int, bool) {
	if name == colTs {
		return 0, false
	}
	if col, ok := schema.ref(name); ok {
		return col.idx, col.kind == KindBytes
	}
	return schema.attrsByteCol()
}

func (p *fetchPlan) readRangedFilteredPart(
	ctx context.Context, part *part, reserve func(int64) error, onlyIfPruned bool,
) (bool, error) {
	bounds, ok := p.rangedFilterBounds(ctx, part)
	if !ok {
		return false, nil
	}
	return p.scanRangedFilteredPart(ctx, part, bounds, reserve, onlyIfPruned)
}

func (p *fetchPlan) scanRangedFilteredPart(
	ctx context.Context, part *part, bounds rangedFilterBounds, reserve func(int64) error, onlyIfPruned bool,
) (bool, error) {
	rejects, held := p.granuleBloomRejects(ctx, part, fetchAdd(bounds.timestamps, fetchAdd(bounds.filter, bounds.payload)))
	defer p.memory.release(held)
	if onlyIfPruned && len(rejects) == 0 {
		return false, nil
	}
	lazyTimestamps := p.start <= part.minTime && part.maxTime <= p.end &&
		!slices.ContainsFunc(p.conds, func(c fetch.Condition) bool { return c.Column == colTs })
	if !lazyTimestamps {
		if err := reserve(bounds.timestamps); err != nil {
			return true, err
		}
	}

	scan := rangedFilterScan{
		rangedPartScan: rangedPartScan{
			part: part, marks: part.granuleTimes(ctx), rows: part.reader.Manifest().GranuleSize,
			cells: p.seedCells, payloadBytes: bounds.payload,
		},
		bounds:         bounds,
		rejects:        rejects,
		lazyTimestamps: lazyTimestamps,
	}
	defer scan.cursors.close()
	if scan.rows <= 0 {
		scan.rows = mergeGranuleRows
	}
	if len(scan.cells) != len(p.sel.bytes) {
		scan.cells = make([]int64, len(p.sel.bytes))
	}
	// Each cursor walks forward in physical row order even on parts with out-of-order streams.
	slices.SortFunc(p.matched, func(a, b streamRange) int { return a.start - b.start })
	for _, sr := range p.matched {
		if err := p.readRangedFilteredStream(ctx, &scan, sr, reserve); err != nil {
			return true, err
		}
	}
	p.partsFilteredRanged++
	return true, nil
}

type rangedFilterScan struct {
	rangedPartScan

	bounds         rangedFilterBounds
	conds          []rangedCondition
	rejects        []rowRange
	lazyTimestamps bool
	projected      time.Duration
	projectionRan  bool
}

func (s *rangedFilterScan) clipRejects(lo, end int) (int, bool) {
	for len(s.rejects) != 0 && s.rejects[0].end <= lo {
		s.rejects = s.rejects[1:]
	}
	if len(s.rejects) == 0 {
		return end, false
	}
	if skip := s.rejects[0]; skip.start <= lo {
		return min(end, skip.end), true
	}
	return min(end, s.rejects[0].start), false
}

func (p *fetchPlan) openRangedConditions(
	ctx context.Context, scan *rangedFilterScan, reserve func(int64) error,
) error {
	if scan.conds != nil {
		return nil
	}
	if err := reserve(scan.bounds.filter); err != nil {
		return err
	}
	if err := openRangedColumns(ctx, scan.part, &scan.cursors, p.condSel); err != nil {
		return err
	}
	scan.conds = p.rangedConditions(scan.part.schema, &scan.cursors)
	return nil
}

func (p *fetchPlan) readRangedFilteredStream(
	ctx context.Context, scan *rangedFilterScan, sr streamRange, reserve func(int64) error,
) error {
	var acc *recordCols
	emit := func(lo, hi int) error {
		if started := p.timing.Start(); !started.IsZero() {
			scan.projectionRan = true
			defer func() { scan.projected += time.Since(started) }()
		}
		if acc == nil {
			var err error
			acc, err = p.rangedAccumulator(ctx, &scan.rangedPartScan, sr, scan.bounds.remaining, reserve)
			if err != nil {
				return err
			}
		}
		if scan.lazyTimestamps {
			return p.appendRangedHits(ctx, scan, acc, lo, hi, reserve)
		}
		return p.appendRangedRows(&scan.cursors, acc, scan.cells, lo, hi)
	}
	visit := func(lo, end int) error {
		return p.matchRangedSpan(ctx, scan, lo, end, reserve, emit)
	}
	if scan.lazyTimestamps {
		return visit(sr.start, sr.end)
	}
	return p.walkRangedWindows(ctx, &scan.rangedPartScan, sr, visit)
}

// appendRangedHits opens timestamps on the first hit and clips output to one
// timestamp block at a time, independently of the filter column's block size.
func (p *fetchPlan) appendRangedHits(
	ctx context.Context, scan *rangedFilterScan, acc *recordCols, lo, hi int, reserve func(int64) error,
) error {
	if !scan.tsOpened {
		if err := reserve(scan.bounds.timestamps); err != nil {
			return err
		}
		if err := scan.openTimestamps(ctx); err != nil {
			return err
		}
	}
	ts := &scan.cursors.ts
	for lo < hi {
		if err := ts.ensure(lo); err != nil {
			return err
		}
		end := min(hi, ts.hi)
		if err := p.appendRangedRows(&scan.cursors, acc, scan.cells, lo, end); err != nil {
			return err
		}
		lo = end
	}
	return nil
}

func (p *fetchPlan) matchRangedSpan(
	ctx context.Context, scan *rangedFilterScan, lo, end int, reserve func(int64) error, emit func(lo, hi int) error,
) error {
	for lo < end {
		if scan.lazyTimestamps {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		spanEnd, skipped := scan.clipRejects(lo, end)
		if skipped {
			p.granuleBloomRowsSkipped += int64(spanEnd - lo)
			lo = spanEnd
			continue
		}
		if err := p.openRangedConditions(ctx, scan, reserve); err != nil {
			return err
		}
		hi, err := loadRangedSpan(&scan.cursors, p.condSel, lo, spanEnd)
		if err != nil {
			return err
		}
		for i := range scan.conds {
			scan.conds[i].bindMemo()
		}
		p.rangedFilterRows += int64(hi - lo)
		started, prev := p.timing.Start(), scan.projected
		scan.projectionRan = false
		err = walkRangedMatches(scan.conds, lo, hi, emit)
		if !started.IsZero() {
			projection := scan.projected - prev
			p.timing.Add(obs.FetchFilter, time.Since(started)-projection)
			if scan.projectionRan {
				p.timing.Add(obs.FetchProjection, projection)
			}
		}
		if err != nil {
			return err
		}
		lo = hi
	}
	return nil
}

// walkRangedMatches emits contiguous spans without keeping a part-wide list of hits.
func walkRangedMatches(conds []rangedCondition, lo, hi int, emit func(lo, hi int) error) error {
	first := -1
	for row := lo; row < hi; row++ {
		if matchesRanged(conds, row) {
			if first < 0 {
				first = row
			}
		} else if first >= 0 {
			if err := emit(first, row); err != nil {
				return err
			}
			first = -1
		}
	}
	if first >= 0 {
		return emit(first, hi)
	}
	return nil
}

type rangedCondition struct {
	cond  *fetch.Condition
	attr  bool
	ints  *intCursor
	bytes *byteCursor

	table block.DictGen
	memo  []uint8
}

func (p *fetchPlan) rangedConditions(schema *Schema, c *partCursor) []rangedCondition {
	out := make([]rangedCondition, len(p.conds))
	for i := range out {
		cond := &p.conds[i]
		rc := &out[i]
		rc.cond = cond
		if cond.Column == colTs {
			rc.ints = &c.ts
		} else if ref, ok := schema.ref(cond.Column); ok && ref.kind == KindInt64 {
			rc.ints = &c.ints[ref.idx]
		} else if k, ok := filterByteColumn(schema, cond.Column); ok {
			_, fixed := schema.ref(cond.Column)
			rc.attr, rc.bytes = !fixed, &c.bytes[k]
		}
	}
	return out
}

func (c *rangedCondition) bindMemo() {
	if c.bytes == nil || c.bytes.constant || c.bytes.col.IDWidth == 0 {
		return
	}
	gen := c.bytes.g.Table()
	if c.table == gen && !gen.IsZero() {
		return
	}
	if c.memo == nil {
		c.memo = make([]uint8, rangedFilterMemoEntries)
	}
	clear(c.memo[:min(len(c.memo), len(c.bytes.col.Entries))])
	c.table = gen
}

func matchesRanged(conds []rangedCondition, row int) bool {
	for i := range conds {
		if !conds[i].match(row) {
			return false
		}
	}
	return true
}

func (c *rangedCondition) match(row int) bool {
	switch {
	case c.ints != nil:
		return c.cond.Match(signal.IntValue(c.ints.at(row)))
	case c.bytes == nil:
		return c.cond.Match(signal.EmptyValue())
	case c.bytes.constant || c.bytes.col.IDWidth == 0:
		return c.matchBytes(c.bytes.at(row))
	default:
		id := dictEntryID(&c.bytes.col, row-c.bytes.lo)
		switch c.memo[id] {
		case memoMatch:
			return true
		case memoNoMatch:
			return false
		}
		if c.matchBytes(c.bytes.col.Entries[id]) {
			c.memo[id] = memoMatch
			return true
		}
		c.memo[id] = memoNoMatch
		return false
	}
}

func (c *rangedCondition) matchBytes(cell []byte) bool {
	if !c.attr {
		set := c.cond.AnyEqual
		return (len(set) == 0 || fetch.InAnyEqual(set, cell)) && c.cond.Match(signal.StringValue(cell))
	}
	value, found, err := signal.LookupAttribute(cell, c.cond.Column)
	if err != nil || !found {
		value = signal.EmptyValue()
	}
	return c.cond.Match(value)
}
