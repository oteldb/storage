package engine

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/memsize"
)

func (r *seriesBlockReader) ensureGeometry(ctx context.Context) error {
	if !r.part.variable || r.geometry != nil {
		return nil
	}
	for _, name := range []string{colTs, colValue, colSF} {
		desc, ok := r.part.reader.ColumnDescByName(name)
		if !ok || desc.Const {
			continue
		}
		if desc.MaxBlockRows == 0 {
			return errors.Wrap(block.ErrCorrupt, "mixed numeric chunk geometry")
		}
		d, err := r.partGeometry(ctx, name)
		if err != nil {
			return err
		}
		r.geometry = d
		return nil
	}
	return errors.Wrap(block.ErrCorrupt, "missing metric chunk geometry")
}

func (r *seriesBlockReader) rangeBlocks(ctx context.Context, rng rowRange) (int, int, error) {
	if !r.part.variable {
		return rng.start / r.blockRows, (rng.end - 1) / r.blockRows, nil
	}
	if err := r.ensureGeometry(ctx); err != nil {
		return 0, 0, err
	}
	first, err := r.geometry.BlockForRow(rng.start)
	if err != nil {
		return 0, 0, err
	}
	last, err := r.geometry.BlockForRow(rng.end - 1)
	if err != nil {
		return 0, 0, err
	}
	lo, _ := r.geometry.BlockSpan(first)
	_, hi := r.geometry.BlockSpan(last)
	aligned := lo == rng.start && hi == rng.end
	shared := r.part.sharedChunks && first == last && rng.end-rng.start == 1 && hi-lo <= sparseMetricChunkRows
	if !aligned && !shared {
		return 0, 0, errors.Wrap(block.ErrCorrupt, "chunk crosses series boundary")
	}
	return first, last, nil
}

func (r *seriesBlockReader) blockSpan(b int) (int, int) {
	if r.part.variable {
		return r.geometry.BlockSpan(b)
	}
	lo := b * r.blockRows
	return lo, min(lo+r.blockRows, r.part.rows())
}

func (r *seriesBlockReader) chunkInWindow(ctx context.Context, b int, start, end int64) bool {
	if r.constantTime {
		return r.timestamp >= start && r.timestamp <= end
	}
	if !r.part.variable {
		return blockInWindow(r.granules(ctx), b, start, end)
	}
	if r.geometry == nil {
		return true
	}
	lo, hi, ok := r.geometry.BlockTimeBounds(b)
	return !ok || hi >= start && lo <= end
}

func (r *seriesBlockReader) checkColumnGeometry(ctx context.Context, name string, b int) error {
	if err := r.ensureGeometry(ctx); err != nil {
		return err
	}
	desc, ok := r.part.reader.ColumnDescByName(name)
	if !ok {
		return errors.Wrap(block.ErrCorrupt, "missing numeric chunk column")
	}
	if desc.Const {
		return nil
	}
	if desc.MaxBlockRows == 0 {
		return errors.Wrap(block.ErrCorrupt, "missing variable numeric geometry")
	}
	other, err := r.partGeometry(ctx, name)
	if err != nil {
		return err
	}
	lo, hi := r.geometry.BlockSpan(b)
	otherLo, otherHi := other.BlockSpan(b)
	if other.NumBlocks() != r.geometry.NumBlocks() || lo != otherLo || hi != otherHi {
		return errors.Wrap(block.ErrCorrupt, "numeric chunk geometry differs")
	}
	return nil
}

func (r *seriesBlockReader) variableWindowBlocks(ctx context.Context, ranges []rowRange, start, end int64) ([]int, error) {
	if err := r.ensureGeometry(ctx); err != nil {
		return nil, err
	}
	var out []int
	for _, rng := range ranges {
		if rng.start >= rng.end {
			continue
		}
		first, last, err := r.rangeBlocks(ctx, rng)
		if err != nil {
			return nil, err
		}
		for b := first; b <= last; b++ {
			if r.chunkInWindow(ctx, b, start, end) {
				out = append(out, b)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func (p *enginePlan) variableDecodeEstimate(ctx context.Context, pt *part, ranges []rowRange, need colNeed) (int64, error) {
	total := int64(cap(ranges))*16 + memsize.Of[seriesBlockReader]()
	var selected, extra int64
	for _, r := range ranges {
		rows := r.end - r.start
		selected += int64(rows)
		if pt.sharedChunks && rows == 1 {
			extra += sparseMetricChunkRows - 1
		}
	}
	pinned := min(int64(pt.rows()), selected+extra)
	columns := []string{colTs}
	if need.values {
		columns = append(columns, colValue)
		if pt.hasSF {
			columns = append(columns, colSF)
		}
	}
	workspaceColumns := columns
	if time, ok := pt.reader.ColumnDescByName(colTs); !need.values && ok && time.Const {
		// With constant timestamps the first nonconstant numeric column supplies the row geometry.
		for _, name := range []string{colValue, colSF} {
			if desc, ok := pt.reader.ColumnDescByName(name); ok && !desc.Const {
				workspaceColumns = append(workspaceColumns, name)
				break
			}
		}
	}
	for _, name := range workspaceColumns {
		desc, ok := pt.reader.ColumnDescByName(name)
		if !ok {
			return 0, errors.Wrap(block.ErrCorrupt, "missing chunk column")
		}
		if desc.Const {
			continue
		}
		size, err := p.variableMetadataEstimate(ctx, pt, name, ranges, selected)
		if err != nil {
			return 0, err
		}
		total += size
	}
	// One reservation covers metadata discovery and the largest possible touched-block set.
	// No directory is opened while waiting for another reservation.
	chunks := selected
	descriptors := pt.reader.Manifest().Columns
	for i := range descriptors {
		c := &descriptors[i]
		if c.MaxBlockRows > 0 {
			chunks = min(chunks, c.Sizing.NumGranules)
			break
		}
	}
	total += chunks * (8 + int64(len(columns))*(8+variableChunkEntryOverhead))
	total += pinned * 8 * int64(len(columns))
	if !p.countOnly {
		total += selected * 8 * int64(len(columns))
	}
	return total, nil
}

func (p *enginePlan) variableMetadataEstimate(
	ctx context.Context, pt *part, name string, ranges []rowRange, selected int64,
) (int64, error) {
	if reader := p.blockReaders[pt]; reader != nil {
		if size, ok := pt.reader.MetricPageBound(ctx, name, int64(len(ranges)), selected); ok {
			cid, _ := metricNumericColumn(name)
			reader.pagedColumns[cid] = true
			// All paged columns share one copy of the selected ranges.
			if reader.pagedRanges == nil {
				reader.pagedRanges = make([]block.MetricPageRange, 0, len(ranges))
				for _, rng := range ranges {
					reader.pagedRanges = append(reader.pagedRanges, block.MetricPageRange{Start: rng.start, End: rng.end})
				}
				size += int64(len(ranges)) * memsize.Of[block.MetricPageRange]()
			}
			return size, nil
		}
	}
	retained, open, ok := pt.reader.ScanBound(ctx, name, 0)
	if !ok {
		return 0, errors.New("cannot bound variable chunk metadata")
	}
	return retained + open + (4 << 10), nil
}

func variableMetricSchema(r *block.PartReader) (bool, bool, error) {
	var variable, shared bool
	descriptors := r.Manifest().Columns
	for i := range descriptors {
		variable = variable || descriptors[i].MaxBlockRows > 0
	}
	if !variable {
		return false, false, nil
	}
	var chunks int64 = -1
	for _, name := range []string{colTs, colValue, colSF} {
		d, ok := r.ColumnDescByName(name)
		if !ok {
			if name == colSF {
				continue
			}
			return false, false, errors.Wrap(block.ErrCorrupt, "missing variable metric column")
		}
		if d.Const {
			continue
		}
		if d.MaxBlockRows == 0 || d.MaxBlockRows != r.Manifest().GranuleSize {
			return false, false, errors.Wrap(block.ErrCorrupt, "inconsistent variable metric schema")
		}
		if chunks >= 0 && (chunks != d.Sizing.NumGranules || shared != d.SharedRows) {
			return false, false, errors.Wrap(block.ErrCorrupt, "numeric chunk layout differs")
		}
		chunks, shared = d.Sizing.NumGranules, d.SharedRows
	}
	return true, shared, nil
}

func (p *enginePlan) fallbackDecodeEstimate(ctx context.Context, pt *part, need colNeed, cols int64) (int64, error) {
	if !pt.variable {
		return int64(pt.rows()) * 8 * cols, nil
	}
	return p.variableDecodeEstimate(ctx, pt, []rowRange{{start: 0, end: pt.rows()}}, need)
}

func (r *seriesBlockReader) readTimestampChunk(ctx context.Context, b int) ([]int64, error) {
	desc, _ := r.part.reader.ColumnDescByName(colTs)
	if desc.Const {
		n, err := r.chunkRows(b)
		if err != nil {
			return nil, err
		}
		out := r.chunkI64Buffer(n)
		out = out[:n]
		for i := range out {
			out[i] = desc.ConstInt64
		}
		return out, nil
	}
	if r.tsDec == nil {
		d, err := r.partDecoder(ctx, colTs)
		if err != nil {
			return nil, err
		}
		r.tsDec = d
	}
	n, err := r.chunkRows(b)
	if err != nil {
		return nil, err
	}
	return r.tsDec.DecodeInt64Into(b, r.chunkI64Buffer(n))
}

func (r *seriesBlockReader) readFloatChunk(ctx context.Context, decoder **block.Decoder, name string, b int) ([]float64, error) {
	desc, _ := r.part.reader.ColumnDescByName(name)
	if desc.Const {
		n, err := r.chunkRows(b)
		if err != nil {
			return nil, err
		}
		out := r.chunkF64Buffer(n)
		out = out[:n]
		for i := range out {
			out[i] = desc.ConstFloat64
		}
		return out, nil
	}
	if *decoder == nil {
		d, err := r.partDecoder(ctx, name)
		if err != nil {
			return nil, err
		}
		*decoder = d
	}
	n, err := r.chunkRows(b)
	if err != nil {
		return nil, err
	}
	return (*decoder).DecodeFloat64Into(b, r.chunkF64Buffer(n))
}

// The compact key map allowance includes bucket slack and amortized per-part maps.
var variableChunkEntryOverhead = memsize.Of[blockEntry]() + 96

func (r *seriesBlockReader) chunkCacheBytes(capacity int) int64 {
	n := int64(capacity) * 8
	if r.part.variable {
		n += variableChunkEntryOverhead
	}
	return n
}

func (r *seriesBlockReader) chunkI64Buffer(n int) []int64 {
	if r.part.variable {
		return r.engine.blockCache.i64Free.getCapacity(n, true)
	}
	return r.engine.blockCache.getI64Buf(n)
}

func (r *seriesBlockReader) chunkF64Buffer(n int) []float64 {
	if r.part.variable {
		return r.engine.blockCache.f64Free.getCapacity(n, true)
	}
	return r.engine.blockCache.getF64Buf(n)
}

func (r *seriesBlockReader) chunkRows(b int) (int, error) {
	if r.part.variable {
		if r.geometry == nil || b < 0 || b >= r.geometry.NumBlocks() {
			return 0, errors.Wrap(block.ErrCorrupt, "chunk index outside directory")
		}
	} else {
		rows := r.part.rows()
		if rows <= 0 || r.blockRows <= 0 || b < 0 || b > (rows-1)/r.blockRows {
			return 0, errors.Wrap(block.ErrCorrupt, "block index outside part")
		}
	}
	lo, hi := r.blockSpan(b)
	if lo < 0 || hi <= lo || hi > r.part.rows() {
		return 0, errors.Wrap(block.ErrCorrupt, "invalid chunk span")
	}
	return hi - lo, nil
}
