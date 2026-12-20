package block

import (
	"encoding/binary"
	"sort"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/bitstream"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

func (d blockDir) span(blk, rows int) (int, int) {
	if blk < 0 {
		return rows, rows
	}
	if d.chunks != nil {
		if blk >= d.chunks.count {
			return rows, rows
		}
		return int(d.chunks.row(blk)), int(d.chunks.row(blk + 1))
	}
	if d.rowStarts != nil {
		if blk+1 >= len(d.rowStarts) {
			return rows, rows
		}
		return int(d.rowStarts[blk]), int(d.rowStarts[blk+1])
	}
	lo := blk * d.blockRows
	return lo, min(lo+d.blockRows, rows)
}

func (d blockDir) blockAt(row int) int {
	if d.chunks != nil {
		return d.chunks.blockAt(row)
	}
	if d.rowStarts == nil {
		return row / d.blockRows
	}
	return sort.Search(len(d.rowStarts), func(i int) bool { return d.rowStarts[i] > int64(row) }) - 1
}

func readChunkRows(c *dirCursor, d *blockDir, chk dirCheck) error {
	if !chk.checked {
		return errors.Wrap(ErrCorrupt, "variable chunks require checksums")
	}
	if len(d.frameRaw) != d.granules {
		return errors.Wrap(ErrCorrupt, "chunks must use independent frames")
	}
	for i, f := range d.gFrame {
		if int(f) != i {
			return errors.Wrap(ErrCorrupt, "chunks share a compression frame")
		}
	}
	var err error
	d.chunks, err = readChunkGeometry(c, d.granules, chk)
	if err != nil {
		return err
	}
	return nil
}

// BlockForRow returns the chunk containing row.
func (d *Decoder) BlockForRow(row int) (int, error) {
	if row < 0 || row >= d.rows {
		return 0, errors.New("block: row outside column")
	}
	if d.paged != nil {
		return d.paged.blockAt(row)
	}
	return d.streams.dir.blockAt(row), nil
}

// EndGroup completes one streaming row group without sharing its chunks with another group.
func (w *StreamWriter) EndGroup() error {
	if err := w.flushEncodedRun(); err != nil {
		return err
	}
	if !w.independentGroups {
		return errors.New("block: independent groups are disabled")
	}
	rows := w.Rows()
	for _, c := range w.cols {
		if c.rows != rows {
			return errors.New("block: group columns have different row counts")
		}
	}
	for _, c := range w.cols {
		if len(c.stageI64) > 0 {
			if err := c.flushGranuleInt64(c.stageI64); err != nil {
				return err
			}
			c.stageI64 = c.stageI64[:0]
		}
		if len(c.stageF64) > 0 {
			if err := c.flushGranuleFloat64(c.stageF64, 0); err != nil {
				return err
			}
			c.stageF64 = c.stageF64[:0]
			c.groupStarts = c.groupStarts[:0]
		}
	}
	return nil
}

func (c *streamColumn) sealChunk(rows int) error {
	if !c.variable {
		return nil
	}
	c.blk.appendChunkRows(rows)
	if err := c.blk.seal(); err != nil {
		return err
	}
	if c.alt != nil && c.altOK {
		c.alt.appendChunkRows(rows)
		return c.alt.seal()
	}
	return nil
}

func (a *blockAccum) appendChunkRows(rows int) {
	a.chunkRows = append(a.chunkRows, rows)
	a.chunkWireBytes += directoryUvarintBytes(uint64(rows))
	if !a.timeBounds {
		return
	}
	i := len(a.chunkRows) - 1
	var previous int64
	if i > 0 {
		previous = a.minKeys[i-1]
	}
	a.chunkWireBytes += directoryVarintBytes(a.minKeys[i]-previous) + directoryVarintBytes(a.maxKeys[i]-a.minKeys[i])
}

func (c *ColumnDesc) decodeVariableRows(r *bitstream.Reader, version uint32) error {
	n, err := r.ReadUvarint()
	if err != nil || n == 0 || n > chunk.MaxFloatGroupRows {
		return errors.Wrap(ErrCorrupt, "invalid variable row cap")
	}
	byteChunks := c.Kind == KindBytes && version >= manifestVersionByteChunks
	if !c.Blocked || !c.Framed || (!byteChunks && c.SharedDict) || !c.HasSizing || c.Const {
		return errors.Wrap(ErrCorrupt, "invalid variable chunk flags")
	}
	if c.Kind != KindInt64 && c.Kind != KindFloat64 && !byteChunks {
		return errors.Wrap(ErrCorrupt, "invalid variable chunk kind")
	}
	c.MaxBlockRows = int(n)
	return nil
}

func (w *StreamWriter) checkIndependentColumn(c Column) error {
	if !w.independentGroups || c.Kind == KindInt128 {
		return nil
	}
	if !c.Block || (c.Kind != KindInt64 && c.Kind != KindFloat64) {
		return errors.New("block: independent groups require blocked numeric columns")
	}
	if w.granuleSize <= 0 || w.granuleSize > chunk.MaxFloatGroupRows {
		return errors.New("block: independent groups require bounded granules")
	}
	return nil
}

func (c *streamColumn) setIndependentGroups(w *StreamWriter) {
	if !c.variable || c.blk == nil {
		return
	}
	c.blk.dirComp = w.compressorFor(compress.AlgorithmLZ4)
	c.blk.variable = true
	c.blk.pagedNumeric = c.kind == KindInt64 || c.kind == KindFloat64
	c.blk.timeBounds = c.timeBounds
	if c.alt != nil {
		c.alt.variable = true
		c.alt.pagedNumeric = c.blk.pagedNumeric
		c.alt.dirComp = c.blk.dirComp
	}
}

func (c *streamColumn) setChunkLayout(desc *ColumnDesc, rows int) {
	desc.Blocked, desc.Framed = true, true
	if c.variable {
		desc.MaxBlockRows = rows
		desc.TimeBounds = c.timeBounds
		desc.SharedRows = c.sharedRows
	}
}

func (c *dirCursor) varint(field string) (int64, error) {
	v, n := binary.Varint(c.object[c.pos:])
	if n <= 0 {
		return 0, errors.Wrap(ErrCorrupt, field)
	}
	c.pos += n
	return v, nil
}

// BlockTimeBounds returns independently checked int64 chunk bounds when recorded.
func (d *Decoder) BlockTimeBounds(b int) (int64, int64, bool) {
	if d.paged != nil {
		dir, local, _, err := d.paged.forBlock(b)
		if err != nil {
			return 0, 0, false
		}
		return dir.chunks.bounds(local)
	}
	directory := d.streams.dir
	if directory.chunks != nil {
		return directory.chunks.bounds(b)
	}
	if b < 0 || b >= len(directory.minKeys) {
		return 0, 0, false
	}
	return directory.minKeys[b], directory.maxKeys[b], true
}

func (c *ColumnDesc) decodeChunkOptions(r *bitstream.Reader, x byte, version uint32) error {
	if x&xVariable != 0 {
		if err := c.decodeVariableRows(r, version); err != nil {
			return err
		}
	}
	if x&xCompactDir != 0 {
		if c.MaxBlockRows == 0 {
			return errors.Wrap(ErrCorrupt, "compact directory requires variable chunks")
		}
		c.CompactDir = true
	}
	if c.PagedDir && (c.MaxBlockRows == 0 || !c.Footer || c.CompactDir || c.Kind == KindBytes ||
		c.Sizing.NumGranules != c.Sizing.NumFrames || c.Sizing.NumGranules <= metricPageChunks ||
		uint64(c.Sizing.NumGranules) > uint64(^uint(0)>>1)) {
		return errors.Wrap(ErrCorrupt, "invalid paged numeric directory")
	}
	if x&xTimeBounds != 0 {
		if c.MaxBlockRows == 0 || c.Kind != KindInt64 {
			return errors.Wrap(ErrCorrupt, "invalid chunk time bounds")
		}
		c.TimeBounds = true
	}
	if x&xSharedRows != 0 {
		if c.MaxBlockRows == 0 || c.Kind == KindBytes {
			return errors.Wrap(ErrCorrupt, "shared rows require variable chunks")
		}
		c.SharedRows = true
	}
	return nil
}
