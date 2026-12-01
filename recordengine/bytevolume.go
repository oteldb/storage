package recordengine

import (
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// NamedByteVolume folds one record stream into a window grid.
type NamedByteVolume struct {
	Series  signal.Series
	Windows []ByteVolume
}

// ByteVolume counts rows and their total payload bytes in one window.
type ByteVolume struct {
	Rows  int64
	Bytes int64
}

type byteVolumePlan struct {
	grid      fetch.WindowGrid
	read      fetch.Request
	parts     []*part
	ids       []signal.SeriesID
	index     map[signal.SeriesID]int
	result    []NamedByteVolume
	memory    *fetchMemory
	gridBytes int64
}

// ByteVolumes sums a byte column's lengths in (t-width, t] for every selected stream.
func (e *Engine) ByteVolumes(
	ctx context.Context, r fetch.Request, grid fetch.WindowGrid, column string,
) ([]NamedByteVolume, error) {
	ref, ok := e.cfg.Schema.ref(column)
	if !ok || ref.kind != KindBytes || len(r.Conditions) != 0 || r.SecondPass != nil || r.Limit != 0 {
		return nil, errors.New("record byte volume requires a byte column and a stream-only selector")
	}
	if grid.Step <= 0 || grid.Width <= 0 || grid.NumSteps <= 0 ||
		uint64(grid.NumSteps-1) > (uint64(math.MaxInt64)-uint64(grid.Start))/uint64(grid.Step) {
		return nil, errors.New("invalid byte volume grid")
	}

	p := byteVolumePlan{grid: grid, read: r, memory: newFetchMemory(ctx, e.cfg.ReadAdmission)}
	defer p.memory.done()
	defer func() {
		for _, part := range p.parts {
			part.release()
		}
		if len(p.parts) > 0 {
			e.reclaimRetired(ctx)
		}
	}()
	if err := e.captureByteVolume(ctx, ref.idx, &p); err != nil {
		return nil, err
	}

	var matched []streamRange
	lengthColumn := e.cfg.Schema.byteColumn(ref.idx).LengthColumn
	for _, part := range p.parts {
		matched = part.heldStreams(matched[:0], p.ids)
		if len(matched) == 0 {
			continue
		}
		// A column cursor reuses one granule, so visit runs in physical row order.
		slices.SortFunc(matched, func(a, b streamRange) int { return a.start - b.start })
		if err := p.scanPart(ctx, part, matched, column, lengthColumn); err != nil {
			return nil, err
		}
	}

	result := p.result[:0]
	for i := range p.result {
		v := &p.result[i]
		if len(v.Windows) == 0 {
			continue
		}
		var total ByteVolume
		for i, delta := range v.Windows {
			total.Rows += delta.Rows
			total.Bytes += delta.Bytes
			v.Windows[i] = total
		}
		result = append(result, *v)
	}
	return result, nil
}

func (e *Engine) captureByteVolume(ctx context.Context, column int, p *byteVolumePlan) error {
	e.mu.RLock()
	for !e.head.indexSorted() {
		e.mu.RUnlock()
		e.mu.LockState()
		e.head.ensureIndexSorted()
		e.mu.UnlockState()
		e.mu.RLock()
	}
	defer e.mu.RUnlock()

	p.ids = e.head.resolve(p.read.Matchers)
	if len(p.ids) == 0 {
		return nil
	}
	parts := e.readablePartsLocked()
	if err := p.memory.reserve(fetchPlanBytes(len(p.ids), len(parts), 0)); err != nil {
		return err
	}
	slices.SortFunc(p.ids, signal.SeriesID.Compare)
	p.index = make(map[signal.SeriesID]int, len(p.ids))
	p.result = make([]NamedByteVolume, len(p.ids))
	view := e.head.series.View()
	for i, id := range p.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.index[id] = i
		if ref, ok := e.head.series.Ref(id); ok {
			p.result[i].Series = view.At(int(ref), nil)
		}
		if err := p.scanHead(ctx, i, column, e.head.records[id]); err != nil {
			return err
		}
		if err := p.scanHead(ctx, i, column, e.flushing[id]); err != nil {
			return err
		}
	}
	for _, part := range parts {
		if part.maxTime >= p.read.Start && part.minTime <= p.read.End {
			part.acquire()
			p.parts = append(p.parts, part)
		}
	}
	return nil
}

func (p *byteVolumePlan) scanHead(ctx context.Context, stream, column int, rows *recordCols) error {
	if rows == nil {
		return nil
	}
	offsets := rows.bytes[column].offsets
	for i, ts := range rows.ts {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if ts >= p.read.Start && ts <= p.read.End {
			if err := p.add(stream, ts, int64(offsets[i+1]-offsets[i])); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *byteVolumePlan) scanPart(
	ctx context.Context, part *part, runs []streamRange, column, lengthColumn string,
) error {
	// Charge one part at a time. Cursors reuse decode scratch as they cross granules.
	start := p.memoryHeld()
	defer func() { p.memory.release(p.memoryHeld() - start) }()
	if err := reserveBulkProjection(part, colTs, p.memory.reserve); err != nil {
		return err
	}
	ts, err := part.readInt64(ctx, colTs, nil, nil)
	if err != nil {
		return err
	}
	if len(ts) != part.reader.RowCount() {
		return errors.New("byte volume timestamp count differs from part rows")
	}
	var lengths volumeLengthCursor
	defer lengths.close()
	for _, run := range runs {
		win := tsWindow(ts, run.rowRange, p.read.Start, p.read.End)
		if win.start == win.end {
			continue
		}
		if err := lengths.open(ctx, part, column, lengthColumn, p.memory.reserve); err != nil {
			return err
		}
		i := p.index[run.id]
		for row := win.start; row < win.end; row++ {
			if row&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			n, err := lengths.at(row)
			if err != nil {
				return err
			}
			if err := p.add(i, ts[row], n); err != nil {
				return err
			}
		}
	}
	return nil
}

// memoryHeld snapshots the part's transient reservation. Grid backing arrays keep their own charge.
func (p *byteVolumePlan) memoryHeld() int64 {
	if p.memory == nil {
		return 0
	}
	return p.memory.held - p.gridBytes
}

func (p *byteVolumePlan) add(stream int, ts, length int64) error {
	first := firstVolumeStep(p.grid, ts)
	stop := p.grid.NumSteps
	if ts <= math.MaxInt64-p.grid.Width {
		stop = firstVolumeStep(p.grid, ts+p.grid.Width)
	}
	if first >= stop {
		return nil
	}

	v := &p.result[stream]
	if len(v.Windows) == 0 {
		n := fetchMul(int64(p.grid.NumSteps), 16)
		if err := p.memory.reserve(n); err != nil {
			return err
		}
		p.gridBytes += n
		v.Windows = make([]ByteVolume, p.grid.NumSteps)
	}
	v.Windows[first].Rows++
	v.Windows[first].Bytes += length
	if stop < len(v.Windows) {
		v.Windows[stop].Rows--
		v.Windows[stop].Bytes -= length
	}
	return nil
}

func firstVolumeStep(grid fetch.WindowGrid, ts int64) int {
	if ts <= grid.Start {
		return 0
	}
	delta := uint64(ts) - uint64(grid.Start)
	return int(min((delta-1)/uint64(grid.Step)+1, uint64(grid.NumSteps)))
}

type volumeLengthCursor struct {
	ints      intCursor
	bytes     byteCursor
	persisted bool
	opened    bool
}

func (c *volumeLengthCursor) open(
	ctx context.Context, part *part, column, lengthColumn string, reserve func(int64) error,
) error {
	if c.opened {
		return nil
	}
	c.opened = true
	_, c.persisted = part.reader.ColumnDescByName(lengthColumn)
	if c.persisted {
		if err := reserveBulkProjection(part, lengthColumn, reserve); err != nil {
			return err
		}
		return c.ints.open(ctx, part.reader, lengthColumn, 0)
	}
	if err := reserveBulkProjection(part, column, reserve); err != nil {
		return err
	}
	return c.bytes.open(ctx, part.reader, column, 0)
}

func (c *volumeLengthCursor) at(row int) (int64, error) {
	if c.persisted {
		if err := c.ints.ensure(row); err != nil {
			return 0, err
		}
		n := c.ints.at(row)
		if n < 0 {
			return 0, errors.New("negative byte length in part")
		}
		return n, nil
	}
	if err := c.bytes.ensure(row); err != nil {
		return 0, err
	}
	return int64(len(c.bytes.at(row))), nil
}

func (c *volumeLengthCursor) close() {
	_ = c.ints.dec.Close()
	_ = c.bytes.dec.Close()
}
