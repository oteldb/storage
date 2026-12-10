package recordengine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/signal"
)

// HasLogSeverity reports whether a row in the inclusive window has a nonzero severity number or
// nonempty severity text. The column names come from the log schema.
func (e *Engine) HasLogSeverity(ctx context.Context, start, end int64, number, text string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if start > end {
		return false, nil
	}
	n, nOK := e.cfg.Schema.ref(number)
	t, tOK := e.cfg.Schema.ref(text)
	if !nOK || n.kind != KindInt64 || !tOK || t.kind != KindBytes {
		return false, errors.New("invalid log severity columns")
	}

	memory := newFetchMemory(ctx, e.cfg.ReadAdmission)
	defer memory.done()
	parts, present, err := e.captureSeverity(ctx, start, end, n.idx, t.idx, memory)
	if present || err != nil {
		return present, err
	}
	defer func() {
		for _, p := range parts {
			p.release()
		}
		if len(parts) != 0 {
			e.reclaimRetired(ctx)
		}
	}()

	for _, p := range parts {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		found, err := p.hasLogSeverity(ctx, start, end, number, text, memory)
		if found || err != nil {
			return found, err
		}
	}
	return false, nil
}

func (e *Engine) captureSeverity(
	ctx context.Context, start, end int64, number, text int, memory *fetchMemory,
) ([]*part, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, buffers := range [...]map[signal.SeriesID]*recordCols{e.head.records, e.flushing} {
		for _, rows := range buffers {
			if rows.tsMax < start || rows.tsMin > end {
				continue
			}
			for i, ts := range rows.ts {
				if i%mergeGranuleRows == 0 {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
				}
				if start <= ts && ts <= end && (rows.ints[number][i] != 0 || len(rows.bytes[text].at(i)) != 0) {
					return nil, true, nil
				}
			}
		}
	}

	if err := memory.reserve(fetchPlanBytes(0, len(e.parts)+len(e.foreignParts), 0)); err != nil {
		return nil, false, err
	}
	var parts []*part
	for _, p := range e.readablePartsLocked() {
		if p.maxTime >= start && p.minTime <= end {
			p.acquire()
			parts = append(parts, p)
		}
	}
	return parts, false, nil
}

func (p *part) hasLogSeverity(
	ctx context.Context, start, end int64, number, text string, memory *fetchMemory,
) (bool, error) {
	n, nOK := p.reader.ColumnDescByName(number)
	t, tOK := p.reader.ColumnDescByName(text)
	if !nOK || !tOK {
		return false, errors.Wrap(block.ErrCorrupt, "missing log severity column")
	}
	if n.Const && n.ConstInt64 == 0 && t.Const && len(t.ConstBytes) == 0 {
		return false, nil
	}
	allSet := (n.Const && n.ConstInt64 != 0) || (t.Const && len(t.ConstBytes) != 0)
	whole := start <= p.minTime && p.maxTime <= end
	if allSet && (start <= p.minTime || p.maxTime <= end) {
		// The part overlaps the window and at least one endpoint is in it.
		return true, nil
	}

	rows := p.reader.RowCount()
	granuleRows := p.reader.Manifest().GranuleSize
	if granuleRows <= 0 {
		granuleRows = mergeGranuleRows
	}
	var marks []block.Granule
	if !whole {
		marks = p.granuleTimes(ctx)
	}

	scan := severityScan{part: p, memory: memory, number: n, text: t}
	defer scan.close()
	for lo := 0; lo < rows; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		g := lo / granuleRows
		hi := lo + min(rows-lo, granuleRows-lo%granuleRows, mergeGranuleRows)
		if !granuleInWindow(marks, g, start, end) {
			lo = hi
			continue
		}
		covered := whole
		if g < len(marks) {
			mark := marks[g]
			covered = start <= mark.MinKey && mark.MaxKey <= end
			if allSet && (start <= mark.MinKey || mark.MaxKey <= end) {
				return true, nil
			}
		}

		next, found, err := scan.window(ctx, lo, hi, start, end, covered, allSet)
		if found || err != nil {
			return found, err
		}
		lo = next
	}
	return false, nil
}

type severityScan struct {
	part   *part
	memory *fetchMemory
	held   int64

	number, text block.ColumnDesc
	ts, numbers  intCursor
	texts        byteCursor
}

// window examines up to one timestamp block; different column layouts may end before hi.
func (s *severityScan) window(
	ctx context.Context, lo, hi int, start, end int64, covered, allSet bool,
) (next int, present bool, err error) {
	var timestamps []int64
	if !covered {
		timestamps, err = s.timestamps(ctx, lo, hi)
		if err != nil {
			return 0, false, err
		}
		hi = lo + len(timestamps)
	}
	for row := lo; row < hi; row++ {
		if !covered && (timestamps[row-lo] < start || timestamps[row-lo] > end) {
			continue
		}
		if allSet {
			return hi, true, nil
		}
		if found, err := s.present(ctx, row); found || err != nil {
			return hi, found, err
		}
	}
	return hi, false, nil
}

func (s *severityScan) reserve(ctx context.Context, name string) error {
	size, ranged := rangedColumnBytes(ctx, s.part.reader, name)
	if !ranged {
		var n fetchDecodeSize
		if err := n.addColumn(s.part, name, false); err != nil {
			return err
		}
		size = fetchAdd(n.resident, fetchAdd(n.sourceWide, n.workspace))
	}
	if err := s.memory.reserve(size); err != nil {
		return err
	}
	s.held = fetchAdd(s.held, size)
	return nil
}

func (s *severityScan) timestamps(ctx context.Context, lo, hi int) ([]int64, error) {
	if s.ts.name == "" {
		if err := s.reserve(ctx, colTs); err != nil {
			return nil, err
		}
		if err := s.ts.open(ctx, s.part.reader, colTs, 0); err != nil {
			return nil, err
		}
	}
	return s.ts.from(lo, hi)
}

func (s *severityScan) present(ctx context.Context, row int) (bool, error) {
	if !s.number.Const {
		if found, err := s.presentNumber(ctx, row); found || err != nil {
			return found, err
		}
	}
	if s.text.Const {
		return false, nil
	}
	if s.texts.name == "" {
		if err := s.reserve(ctx, s.text.Name); err != nil {
			return false, err
		}
		if err := s.texts.open(ctx, s.part.reader, s.text.Name, 0); err != nil {
			return false, err
		}
	}
	if err := s.texts.ensure(row); err != nil {
		return false, err
	}
	return len(s.texts.at(row)) != 0, nil
}

func (s *severityScan) presentNumber(ctx context.Context, row int) (bool, error) {
	if s.numbers.name == "" {
		if err := s.reserve(ctx, s.number.Name); err != nil {
			return false, err
		}
		if err := s.numbers.open(ctx, s.part.reader, s.number.Name, 0); err != nil {
			return false, err
		}
	}
	if err := s.numbers.ensure(row); err != nil {
		return false, err
	}
	return s.numbers.at(row) != 0, nil
}

func (s *severityScan) close() {
	_ = s.ts.dec.Close()
	_ = s.numbers.dec.Close()
	_ = s.texts.dec.Close()
	s.memory.release(s.held)
}
