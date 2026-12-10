package recordengine

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

const (
	maxPartReaders       = 4
	parallelMinPartRows  = 4 * mergeGranuleRows
	parallelMinPartBytes = 1 << 20
)

// Only the extra readers consume process-wide slots. A request can always make progress itself.
var extraPartReaders atomic.Int32

func takeExtraPartReaders(want int) int {
	limit := int32(runtime.GOMAXPROCS(0) - 1)
	for {
		used := extraPartReaders.Load()
		n := min(int32(want), limit-used)
		if n <= 0 {
			return 0
		}
		if extraPartReaders.CompareAndSwap(used, used+n) {
			return int(n)
		}
	}
}

type parallelPartRead struct {
	bounds  rangedFilterBounds
	scratch int64
	result  *fetchPlan
}

// tryParallelFilteredParts scans a consecutive group so that output, including timestamp ties,
// can be appended in exactly the serial part order. consumed counts the parts already appended.
func (p *fetchPlan) tryParallelFilteredParts(ctx context.Context, parts []*part, limit int) (consumed int, retrySerial bool, err error) {
	if len(parts) < 2 {
		return 0, false, nil
	}
	var jobs [maxPartReaders]parallelPartRead
	n := p.planParallelFilteredParts(ctx, parts[:min(limit, len(parts))], jobs[:])
	if n < 2 {
		return 0, false, nil
	}
	extra := takeExtraPartReaders(n - 1)
	if extra == 0 {
		return 0, false, nil
	}
	defer extraPartReaders.Add(-int32(extra))
	group := jobs[:extra+1]
	p.parallelWorkers = max(p.parallelWorkers, len(group))
	defer func() {
		for i := range group {
			if part := group[i].result; part != nil {
				part.accs = nil
				part.memory.done()
			}
		}
	}()

	if err := p.scanParallelParts(ctx, parts, group); err != nil {
		if errors.Is(err, readbudget.ErrExceeded) {
			p.parallelFallbacks++
			return 0, true, nil
		}
		return 0, false, err
	}
	for i := range group {
		if err := ctx.Err(); err != nil {
			return i, false, err
		}
		if err := p.acceptParallelPart(group[i].result); err != nil {
			if errors.Is(err, readbudget.ErrExceeded) {
				p.parallelFallbacks++
				return i, true, nil
			}
			return i, false, err
		}
	}
	return len(group), false, nil
}

func (p *fetchPlan) planParallelFilteredParts(ctx context.Context, parts []*part, jobs []parallelPartRead) int {
	var workspace int64
	for i, part := range parts {
		if !p.largeFilterScan(part) {
			return i
		}
		if _, ok := p.fixedEqualityColumn(part); ok {
			return i
		}
		bounds, ok := p.rangedFilterBounds(ctx, part)
		if !ok {
			return i
		}
		scratch := fetchPlanBytes(min(len(p.sortedIDs), len(part.ranges)), 1, len(p.conds))
		n := fetchAdd(bounds.timestamps, fetchAdd(bounds.filter, bounds.payload))
		workspace = fetchAdd(workspace, fetchAdd(n, fetchAdd(scratch, granuleBloomQuerySpace)))
		// Leave at least as much headroom for decoded results and optional Bloom pages.
		if !p.memory.hasRoom(fetchMul(workspace, 2)) {
			return i
		}
		jobs[i] = parallelPartRead{bounds: bounds, scratch: scratch}
	}
	return len(parts)
}

func (p *fetchPlan) largeFilterScan(part *part) bool {
	fraction := 1.0
	if width := uint64(part.maxTime) - uint64(part.minTime); width != 0 {
		lo, hi := max(p.start, part.minTime), min(p.end, part.maxTime)
		if hi <= lo {
			return false
		}
		fraction = float64(uint64(hi)-uint64(lo)) / float64(width)
	}
	if fraction*float64(part.reader.RowCount()) >= parallelMinPartRows {
		return true
	}
	var stored int64
	columns := part.reader.Manifest().Columns
	for i := range columns {
		column := &columns[i]
		ref, ok := part.schema.ref(column.Name)
		if ok && ((ref.kind == KindInt64 && p.condSel.ints[ref.idx]) ||
			(ref.kind == KindBytes && p.condSel.bytes[ref.idx])) {
			stored = fetchAdd(stored, column.Bytes)
		}
	}
	return fraction*float64(stored) >= parallelMinPartBytes
}

func (p *fetchPlan) scanParallelParts(ctx context.Context, parts []*part, jobs []parallelPartRead) error {
	scanCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	scan := func(i int) {
		if scanCtx.Err() != nil {
			return
		}
		job := &jobs[i]
		worker := &fetchPlan{
			e: p.e, timing: p.timing, start: p.start, end: p.end,
			sel: p.sel, condSel: p.condSel, conds: p.conds, bloomHints: p.bloomHints,
			sortedIDs: p.sortedIDs,
			memory:    &fetchMemory{budget: p.memory.budget, shared: p.memory.shared},
		}
		job.result = worker
		if err := worker.scanParallelPart(scanCtx, parts[i], job.bounds, job.scratch); err != nil {
			cancel(err)
		}
	}
	for i := 1; i < len(jobs); i++ {
		wg.Go(func() { scan(i) })
	}
	scan(0)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	return context.Cause(scanCtx)
}

func (p *fetchPlan) scanParallelPart(ctx context.Context, part *part, bounds rangedFilterBounds, scratch int64) error {
	if err := p.memory.reserve(scratch); err != nil {
		return err
	}
	p.accs = make(map[signal.SeriesID]*recordCols)
	p.matched = part.heldStreams(nil, p.sortedIDs)
	temporary := scratch
	defer func() {
		p.matched = nil
		p.memory.release(temporary)
	}()
	reserve := func(n int64) error {
		if err := p.memory.reserve(n); err != nil {
			return err
		}
		temporary = fetchAdd(temporary, n)
		return nil
	}
	_, err := p.scanRangedFilteredPart(ctx, part, bounds, reserve, false)
	return err
}

func (p *fetchPlan) acceptParallelPart(src *fetchPlan) error {
	// Validate the whole part before changing any result. If the copy cannot be admitted, the
	// caller can discard this part and the rest of the group and scan them serially.
	var copyBytes int64
	for id, cols := range src.accs {
		if dst := p.accs[id]; dst != nil {
			if name, over := dst.appendRangeOverflows(cols, 0, cols.len()); over {
				return errColumnTooLarge(name)
			}
			copyBytes = src.memory.held
		}
	}
	if err := p.memory.reserve(copyBytes); err != nil {
		return err
	}
	for id, cols := range src.accs {
		if dst := p.accs[id]; dst != nil {
			dst.appendRange(cols, 0, cols.len())
		} else {
			p.accs[id] = cols
		}
	}
	// Both plans charge the same budgets. Transfer the child's result lifetime to the iterator.
	p.memory.held += src.memory.held
	src.memory.held = 0
	src.accs = nil
	p.memory.release(copyBytes)
	p.partsReadParallel++
	p.partsFilteredRanged += src.partsFilteredRanged
	p.rangedFilterRows += src.rangedFilterRows
	p.granuleBloomRowsSkipped += src.granuleBloomRowsSkipped
	return nil
}
