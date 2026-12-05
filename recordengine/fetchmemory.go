package recordengine

import (
	"context"
	"math"
	"slices"
	"sync"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

type fetchMemory struct {
	budget *readbudget.Budget
	shared *readbudget.Budget
	held   int64
	once   sync.Once

	dropReadAhead func()
}

func newFetchMemory(ctx context.Context, shared *readbudget.Budget) *fetchMemory {
	budget := readbudget.From(ctx)
	if budget == shared {
		shared = nil
	}
	if budget == nil && shared == nil {
		return nil
	}
	return &fetchMemory{budget: budget, shared: shared}
}

func (m *fetchMemory) hasRoom(n int64) bool {
	return (m.budget == nil || n <= m.budget.Remaining()) &&
		(m.shared == nil || n <= m.shared.Remaining())
}

func (m *fetchMemory) reserve(n int64) error {
	if m == nil || n <= 0 {
		return nil
	}
	err := m.tryReserve(n)
	if err != nil && m.dropReadAhead != nil {
		drop := m.dropReadAhead
		m.dropReadAhead = nil
		drop()
		return m.tryReserve(n)
	}
	return err
}

func (m *fetchMemory) tryReserve(n int64) error {
	if err := m.budget.Reserve(n); err != nil {
		return err
	}
	if err := m.shared.Reserve(n); err != nil {
		m.budget.Release(n)
		return errors.Wrap(err, "shared record read memory")
	}
	m.held += n
	return nil
}

func (m *fetchMemory) release(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.shared.Release(n)
	m.budget.Release(n)
	m.held -= n
}

func (m *fetchMemory) done() {
	if m == nil {
		return
	}
	m.once.Do(func() { m.release(m.held) })
}

func fetchAdd(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func fetchMul(a, b int64) int64 {
	if a > 0 && b > math.MaxInt64/a {
		return math.MaxInt64
	}
	return a * b
}

func fetchPlanBytes(streams, parts, conditions int) int64 {
	// Sorted stream IDs, identity references and stream-range scratch.
	return fetchAdd(fetchMul(int64(streams), 192), fetchAdd(fetchMul(int64(parts), 32), fetchMul(int64(conditions), 256)))
}

func (p *fetchPlan) accumulator(id signal.SeriesID) (*recordCols, error) {
	if acc := p.accs[id]; acc != nil {
		return acc, nil
	}
	schema := p.e.cfg.Schema
	perStream := int64(1024) + int64(schema.numInts())*memsize.Of[[]int64]() + int64(schema.numBytes())*memsize.Of[byteCol]()
	if err := p.memory.reserve(perStream); err != nil {
		return nil, err
	}
	acc := newRecordCols(schema, 0, p.sel)
	p.accs[id] = acc
	return acc, nil
}

// reserveRows covers selected output, append growth/copy, stable sorting, byte views and top-N
// scratch. It counts actual surviving cells rather than a source part's average row width.
func (p *fetchPlan) reserveRows(rows, bytes int64) error {
	return p.memory.reserve(p.outputBytes(rows, bytes))
}

func (p *fetchPlan) outputBytes(rows, bytes int64) int64 {
	fixed, views := int64(8), int64(0)
	for _, selected := range p.sel.ints {
		if selected {
			fixed += 8
		}
	}
	for _, selected := range p.sel.bytes {
		if selected {
			fixed += 4
			views += 24
		}
	}
	// An append can hold old capacity plus its doubled replacement. Sorting needs the same
	// three-copy allowance; indices, filtering and the two top-N heaps add at most 48 B/row.
	return fetchAdd(fetchMul(rows, fetchAdd(fetchMul(3, fixed), views+48)), fetchMul(3, bytes))
}

func (p *fetchPlan) seedBudgetedHead() error {
	if key, ok := p.headTraceKey(); ok {
		h := p.e.head
		if err := p.seedTraceHead(h.records, &h.trace, key); err != nil {
			return err
		}
		return p.seedTraceHead(p.e.flushing, &h.detachedTrace, key)
	}

	for _, id := range p.sortedIDs {
		if err := p.seedBudgeted(id, p.e.head.records[id]); err != nil {
			return err
		}
		if err := p.seedBudgeted(id, p.e.flushing[id]); err != nil {
			return err
		}
	}
	return nil
}

func (p *fetchPlan) seedBudgeted(id signal.SeriesID, src *recordCols) error {
	if src == nil || src.len() == 0 || src.tsMax < p.start || src.tsMin > p.end {
		return nil
	}
	if len(p.conds) != 0 {
		return p.seedFilteredHead(id, src)
	}
	rows := 0
	cells := p.seedCells
	clear(cells)
	for i, ts := range src.ts {
		if ts < p.start || ts > p.end {
			continue
		}
		rows++
		for k, selected := range p.sel.bytes {
			if selected {
				cells[k] = fetchAdd(cells[k], int64(len(src.bytes[k].at(i))))
			}
		}
	}
	if rows == 0 {
		return nil
	}
	acc, err := p.accumulator(id)
	if err != nil {
		return err
	}
	if err := p.prepareRows(acc, rows, cells); err != nil {
		return err
	}
	return appendColsWindow(src, acc, p.start, p.end)
}

// seedFilteredHead tests predicates under the head snapshot lock before copying payloads.
func (p *fetchPlan) seedFilteredHead(id signal.SeriesID, src *recordCols) error {
	var matched [128]int
	hits := matched[:0]
	cells := p.seedCells
	clear(cells)
	appendHits := func() error {
		acc, err := p.accumulator(id)
		if err != nil {
			return err
		}
		if err := p.prepareRows(acc, len(hits), cells); err != nil {
			return err
		}
		for _, i := range hits {
			acc.appendRow(src, i)
		}
		hits = hits[:0]
		clear(cells)
		return nil
	}
	for i, ts := range src.ts {
		if ts < p.start || ts > p.end || !src.rowMatches(i, p.conds) {
			continue
		}
		for k, selected := range p.sel.bytes {
			if selected {
				cells[k] = fetchAdd(cells[k], int64(len(src.bytes[k].at(i))))
			}
		}
		hits = append(hits, i)
		if len(hits) == len(matched) {
			if err := appendHits(); err != nil {
				return err
			}
		}
	}
	if len(hits) != 0 {
		return appendHits()
	}
	return nil
}

func (p *fetchPlan) prepareRows(acc *recordCols, rows int, cells []int64) error {
	var bytes int64
	for k, n := range cells {
		if n > byteColCap-int64(len(acc.bytes[k].data)) {
			return errColumnTooLarge(acc.schema.byteColumn(k).Name)
		}
		bytes = fetchAdd(bytes, n)
	}
	if err := p.reserveRows(int64(rows), bytes); err != nil {
		return err
	}
	acc.ts = slices.Grow(acc.ts, rows)
	for k, selected := range acc.sel.ints {
		if selected {
			acc.ints[k] = slices.Grow(acc.ints[k], rows)
		}
	}
	for k, selected := range acc.sel.bytes {
		if selected {
			acc.bytes[k].offsets = slices.Grow(acc.bytes[k].offsets, rows)
			acc.bytes[k].growData(cells[k])
		}
	}
	return nil
}
