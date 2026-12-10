package recordengine

import (
	"context"
	"runtime"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/readbudget"
)

type preparedPart struct {
	cols       *lazyCols
	blocks     []int
	held       int64
	bulkOutput int64
	err        error
}

func (p *fetchPlan) readBudgetedParts(ctx context.Context) error {
	var next <-chan preparedPart
	discard := func() {
		if next != nil {
			p.memory.release((<-next).held)
			next = nil
		}
	}
	defer discard()

	parallel := len(p.liveParts) > 1 && runtime.GOMAXPROCS(0) > 1
	readers := 1
	if p.concurrentConditions && len(p.conds) > 0 {
		readers = min(maxPartReaders, runtime.GOMAXPROCS(0))
	}
	for i := 0; i < len(p.liveParts); {
		if err := ctx.Err(); err != nil {
			return err
		}
		if next == nil && readers > 1 {
			consumed, retrySerial, err := p.tryParallelFilteredParts(ctx, p.liveParts[i:], readers)
			if err != nil {
				return err
			}
			if retrySerial {
				readers = 1
			}
			if consumed > 0 {
				i += consumed
				continue
			}
		}
		part := p.liveParts[i]
		ready, err := p.takePrefetchedPart(ctx, next)
		next = nil
		if err != nil {
			return err
		}
		if parallel && i+1 < len(p.liveParts) && ready.err == nil {
			next = p.prefetchPart(ctx, p.liveParts[i+1])
		}
		// A foreground reservation can take the speculative part's allowance back.
		if next != nil {
			p.memory.dropReadAhead = discard
		}
		err = p.readBudgetedPart(ctx, part, ready)
		p.memory.dropReadAhead = nil
		if err != nil {
			return err
		}
		i++
	}
	return nil
}

func (p *fetchPlan) takePrefetchedPart(ctx context.Context, next <-chan preparedPart) (preparedPart, error) {
	if next == nil {
		return preparedPart{}, nil
	}
	ready := <-next
	if err := ctx.Err(); err != nil {
		p.memory.release(ready.held)
		return preparedPart{}, err
	}
	if ready.bulkOutput > 0 && !p.memory.hasRoom(ready.bulkOutput) {
		p.memory.release(ready.held)
		return preparedPart{}, nil
	}
	if ready.held > 0 && ready.err == nil {
		p.partsReadAhead++
	}
	return ready, nil
}

func (p *fetchPlan) prefetchPart(ctx context.Context, part *part) <-chan preparedPart {
	limit := int64(16 << 20)
	for _, budget := range [2]*readbudget.Budget{p.memory.budget, p.memory.shared} {
		if budget != nil {
			limit = min(limit, budget.Remaining()/8)
		}
	}

	n, bulkOutput := p.prefetchPartBytes(ctx, part)
	if n == 0 || n > limit || p.memory.reserve(n) != nil {
		return nil
	}

	next := make(chan preparedPart, 1)
	go func() {
		var ready preparedPart
		if len(p.conds) != 0 {
			matched := part.heldStreams(make([]streamRange, 0, min(len(p.sortedIDs), len(part.ranges))), p.sortedIDs)
			ready = p.decodeFilterInputs(ctx, part, matched)
		} else {
			ready.cols, ready.err = part.readLazyConds(ctx, p.condSel, nil, nil, nil)
			if ready.err == nil {
				ready.err = part.decodeProjected(ctx, ready.cols, p.sel, p.condSel, nil, nil)
			}
		}
		ready.held, ready.bulkOutput = n, bulkOutput
		next <- ready
	}()
	return next
}

func (p *fetchPlan) prefetchPartBytes(ctx context.Context, part *part) (decode, output int64) {
	if len(p.conds) == 0 {
		return p.prefetchBulkPartBytes(part)
	}
	if _, ok := p.fixedEqualityColumn(part); ok {
		return 0, 0
	}
	if _, ranged := p.rangedFilterBounds(ctx, part); ranged {
		return 0, 0
	}
	size, err := p.filterDecodeBytes(part)
	if err != nil {
		return 0, 0
	}
	ranges := fetchMul(int64(min(len(p.sortedIDs), len(part.ranges))), memsize.Of[streamRange]())
	return fetchAdd(size, ranges), 0
}

func (p *fetchPlan) prefetchBulkPartBytes(part *part) (decode, output int64) {
	if !p.smallCoveredPart(part) || !p.coversPartStreams(part) {
		return 0, 0
	}
	var timestamps int64
	if err := reserveBulkProjection(part, colTs, func(size int64) error {
		timestamps = size
		return nil
	}); err != nil {
		return 0, 0
	}
	payload, err := p.fetchDecodeBytes(part, p.sel, false)
	if err != nil {
		return 0, 0
	}
	decode = fetchAdd(timestamps, payload)
	output = p.outputBytes(int64(part.reader.RowCount()), part.rawBytes)
	if !p.memory.hasRoom(fetchAdd(decode, output)) {
		return 0, 0
	}
	return decode, output
}

// coversPartStreams requires the entire part to be projected before a bulk read can run ahead.
func (p *fetchPlan) coversPartStreams(part *part) bool {
	j := 0
	for _, stream := range part.ranges {
		for j < len(p.sortedIDs) && p.sortedIDs[j].Compare(stream.id) < 0 {
			j++
		}
		if j == len(p.sortedIDs) || p.sortedIDs[j] != stream.id {
			return false
		}
	}
	return true
}
