package recordengine

import "context"

// seedLimitedHead uses timestamps to bound the live and flushing head copy. Both heads are mutable
// from the reader's perspective, so their payloads are copied under the existing snapshot lock.
func (p *fetchPlan) seedLimitedHead() error {
	p.wm = &tsHeap{limit: p.limit, reverse: p.reverse}
	for _, id := range p.sortedIDs {
		if err := p.offerHeadTimes(p.e.head.records[id]); err != nil {
			return err
		}
		if err := p.offerHeadTimes(p.e.flushing[id]); err != nil {
			return err
		}
	}
	p.applyWatermark()
	return p.seedBudgetedHead()
}

func (p *fetchPlan) offerHeadTimes(src *recordCols) error {
	if src == nil || src.len() == 0 || src.tsMax < p.start || src.tsMin > p.end {
		return nil
	}
	// Head timestamps can arrive out of order.
	for i, ts := range src.ts {
		if ts >= p.start && ts <= p.end {
			if err := p.offerLimitTimes(src.ts[i : i+1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// offerLimitTimes grows the heap only for timestamps actually seen, even for an arbitrarily large
// limit. Reserve replacement buffers before growing and release the scratch after selection.
func (p *fetchPlan) offerLimitTimes(ts []int64) error {
	h := p.wm
	need := len(h.ts) + min(len(ts), h.limit-len(h.ts))
	if capacity := cap(h.ts); need > capacity {
		next := min(h.limit, max(64, need, capacity+min(capacity, h.limit-capacity)))
		n := fetchMul(int64(next), 8)
		if err := p.memory.reserve(n); err != nil {
			return err
		}
		p.watermarkMem = fetchAdd(p.watermarkMem, n)
		grown := make([]int64, len(h.ts), next)
		copy(grown, h.ts)
		h.ts = grown
	}
	h.add(ts)
	return nil
}

func (p *fetchPlan) applyWatermark() {
	if cutoff, ok := p.wm.watermark(); ok {
		if p.reverse {
			p.start = max(p.start, cutoff)
		} else {
			p.end = min(p.end, cutoff)
		}
	}
}

// readLimitedParts finds the global cutoff using only timestamps. In the second pass the existing
// range projection copies payloads for rows at or above the cutoff in the requested order.
func (p *fetchPlan) readLimitedParts(ctx context.Context) error {
	p.orderPartsForLimit(p.reverse)
	for i, part := range p.liveParts {
		if cutoff, ok := p.wm.watermark(); ok && beyondWatermark(part, cutoff, p.reverse) {
			p.partsSkippedLimit = len(p.liveParts) - i
			break
		}
		if err := p.scanLimitTimestamps(ctx, part); err != nil {
			return err
		}
	}
	p.applyWatermark()
	p.wm = nil
	p.memory.release(p.watermarkMem)
	p.trimLimitedHead()

	for _, part := range p.liveParts[:len(p.liveParts)-p.partsSkippedLimit] {
		if part.maxTime < p.start || part.minTime > p.end {
			continue
		}
		if err := p.projectLimitedPart(ctx, part); err != nil {
			return err
		}
	}
	return nil
}

func (p *fetchPlan) scanLimitTimestamps(ctx context.Context, part *part) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.memory != nil {
		var temporary int64
		if err := reserveBulkProjection(part, colTs, func(n int64) error {
			temporary = n
			return p.memory.reserve(n)
		}); err != nil {
			return err
		}
		defer p.memory.release(temporary)
	}

	p.matched = part.heldStreams(p.matched[:0], p.sortedIDs)
	if blocks := part.windowGranules(ctx, p.matched, p.start, p.end); blocks != nil && len(blocks) == 0 {
		return nil
	}
	var dst []int64
	if p.memory == nil {
		dst = p.e.getI64()
	}
	ts, err := part.readInt64(ctx, colTs, dst, nil)
	if err != nil {
		return err
	}
	if p.memory == nil {
		defer p.e.putI64(ts)
	}

	for _, sr := range p.matched {
		w := tsWindow(ts, sr.rowRange, p.start, p.end)
		n := min(p.limit, w.end-w.start)
		if p.reverse {
			w.start = w.end - n
		} else {
			w.end = w.start + n
		}
		if err := p.offerLimitTimes(ts[w.start:w.end]); err != nil {
			return err
		}
	}
	return nil
}

func (p *fetchPlan) trimLimitedHead() {
	for _, acc := range p.accs {
		idx := acc.rowScratch[:0]
		for i, ts := range acc.ts {
			if ts >= p.start && ts <= p.end {
				idx = append(idx, i)
			}
		}
		if len(idx) < acc.len() {
			acc.gatherRows(idx)
		}
		acc.rowScratch = idx
	}
}

func (p *fetchPlan) projectLimitedPart(ctx context.Context, part *part) error {
	if p.memory != nil {
		return p.readBudgetedPart(ctx, part, preparedPart{})
	}
	p.matched = part.heldStreams(p.matched[:0], p.sortedIDs)
	return p.readUnfilteredPart(ctx, part, p.memory.reserve)
}
