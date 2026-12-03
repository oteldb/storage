package recordengine

import (
	"context"
	"slices"
)

// readUnfilteredPart resolves the timestamp windows before reading any payload columns.
func (p *fetchPlan) readUnfilteredPart(
	ctx context.Context, part *part, reserve func(int64) error,
) error {
	if len(p.matched) == 0 {
		return nil
	}
	if !p.bulkFullPart(part) {
		if handled, err := p.readRangedPart(ctx, part, reserve); handled || err != nil {
			return err
		}
	}
	getI64 := p.e.getI64
	if p.memory != nil {
		getI64 = nil
		if err := reserveBulkProjection(part, colTs, reserve); err != nil {
			return err
		}
	}
	blocks := part.windowGranules(ctx, p.matched, p.start, p.end)
	if blocks != nil && len(blocks) == 0 {
		return nil
	}
	lz, err := part.readLazyConds(ctx, p.condSel, nil, getI64, blocks)
	if err != nil {
		return err
	}
	if getI64 != nil {
		// Sparse projection replaces the timestamp slice. Return the original decode scratch.
		defer func(ts []int64) {
			lz.ts = ts
			p.e.recycleLazyInts(lz)
		}(lz.ts)
	}

	count := p.clipUnfilteredRanges(lz.ts)
	if count == 0 {
		return nil
	}
	if count <= part.reader.RowCount()/8 {
		return p.gatherSparseRanges(ctx, part, lz, blocks, count, reserve)
	}
	if p.memory != nil {
		n, err := p.fetchDecodeBytes(part, p.sel, false)
		if err != nil {
			return err
		}
		if err := reserve(n); err != nil {
			return err
		}
	}
	if err := part.decodeProjected(ctx, lz, p.sel, p.condSel, getI64, blocks); err != nil {
		return err
	}
	return p.gatherUnfilteredRanges(lz)
}

// Bulk gathering pre-sizes the result once when a small part will be consumed in full.
func (p *fetchPlan) bulkFullPart(part *part) bool {
	const maxFullPartBytes = 32 << 20
	if p.start > part.minTime || p.end < part.maxTime || len(p.matched) != len(part.ranges) ||
		part.rawBytes <= 0 || part.rawBytes > maxFullPartBytes {
		return false
	}
	if p.memory == nil {
		return true
	}
	decode, err := p.fetchDecodeBytes(part, p.sel, true)
	if err != nil {
		return false
	}
	// Timestamp and payload decode reservations coexist and can each charge the decode workspace.
	n := fetchAdd(fetchMul(2, decode), p.outputBytes(int64(part.reader.RowCount()), part.rawBytes))
	return (p.memory.budget == nil || n <= p.memory.budget.Remaining()) &&
		(p.memory.shared == nil || n <= p.memory.shared.Remaining())
}

func (p *fetchPlan) clipUnfilteredRanges(ts []int64) int {
	p.windowed = p.windowed[:0]
	var count int
	for _, sr := range p.matched {
		w := tsWindow(ts, sr.rowRange, p.start, p.end)
		if w.start < w.end {
			count += w.end - w.start
			p.windowed = append(p.windowed, streamRange{id: sr.id, rowRange: w})
		}
	}
	return count
}

func (p *fetchPlan) gatherSparseRanges(
	ctx context.Context, part *part, lz *lazyCols, blocks []int, count int, reserve func(int64) error,
) error {
	if err := reserve(fetchMul(int64(count), 16)); err != nil {
		return err
	}
	// Older parts can list streams out of physical row order. The decoder visits ascending rows.
	slices.SortFunc(p.windowed, func(a, b streamRange) int { return a.start - b.start })
	p.hits = slices.Grow(p.hits[:0], count)
	p.hitRuns = p.hitRuns[:0]
	for _, sr := range p.windowed {
		start := len(p.hits)
		for row := sr.start; row < sr.end; row++ {
			p.hits = append(p.hits, row)
		}
		p.hitRuns = append(p.hitRuns, hitRun{id: sr.id, lo: start, hi: len(p.hits)})
	}
	if err := p.projectTimestampHits(ctx, part, lz, blocks, reserve); err != nil {
		return err
	}
	return p.gatherProjectedHits(lz)
}

func (p *fetchPlan) gatherUnfilteredRanges(lz *lazyCols) error {
	for _, sr := range p.windowed {
		acc, err := p.accumulator(sr.id)
		if err != nil {
			return err
		}
		if err := p.prepareRows(acc, sr.end-sr.start, p.rangeCellBytes(lz, sr.start, sr.end)); err != nil {
			return err
		}
		acc.appendLazyRange(lz, sr.start, sr.end)
	}
	return nil
}
