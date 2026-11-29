package recordengine

import (
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

// projectSparseHits compacts projected columns to hit order before the usual gather.
// Condition columns already belong to this fetch and stay live through the gather.
func (p *fetchPlan) projectSparseHits(
	ctx context.Context, part *part, lz *lazyCols, blocks []int, reserve func(int64) error,
) (bool, error) {
	hits := p.hits
	if len(hits) == 0 || len(hits) > part.reader.RowCount()/8 || !slices.IsSorted(hits) {
		return false, nil
	}
	return true, p.projectTimestampHits(ctx, part, lz, blocks, reserve)
}

func (p *fetchPlan) projectTimestampHits(
	ctx context.Context, part *part, lz *lazyCols, blocks []int, reserve func(int64) error,
) error {
	if err := p.reserveHitProjection(reserve); err != nil {
		return err
	}
	lz.ts = compactInts(lz.ts, p.hits)
	return p.projectHitColumns(ctx, part, lz, blocks, nil, reserve)
}

// projectHitColumns gathers projected payloads for matching rows. Timestamps are already in hit order.
func (p *fetchPlan) projectHitColumns(
	ctx context.Context, part *part, lz *lazyCols, blocks []int, fixedValue []byte, reserve func(int64) error,
) error {
	hits := p.hits
	for k, selected := range p.sel.ints {
		if !selected {
			continue
		}
		if p.condSel.ints[k] {
			lz.ints[k] = compactInts(lz.ints[k], hits)
			continue
		}
		name := part.schema.intColumn(k).Name
		col, err := p.projectHitInts(ctx, part, name, blocks, reserve)
		if err != nil {
			return err
		}
		lz.ints[k] = col
	}
	for k, selected := range p.sel.bytes {
		if !selected {
			continue
		}
		cells := make([][]byte, len(hits))
		switch {
		case fixedValue != nil && p.condSel.bytes[k]:
			for i := range cells {
				cells[i] = fixedValue
			}
		case p.condSel.bytes[k]:
			for i, row := range hits {
				cells[i] = lz.cell(k, row)
			}
		default:
			name := part.schema.byteColumn(k).Name
			if err := p.projectHitBytes(ctx, part, name, blocks, cells, reserve); err != nil {
				return err
			}
		}
		lz.bytes[k] = &chunk.DictColumn{Entries: cells}
		lz.rawBlob[k] = rawBytesCol{}
	}
	// Each hit's ordinal is now its row in lz. hitRuns already describes slices of that list.
	for i := range hits {
		hits[i] = i
	}
	return nil
}

func (p *fetchPlan) reserveHitProjection(reserve func(int64) error) error {
	width := 8*int64(p.e.cfg.Schema.numInts()+1) + viewBytes*int64(p.e.cfg.Schema.numBytes())
	return reserve(fetchAdd(fetchMul(int64(len(p.hits)), width), 4096))
}

func compactInts(values []int64, hits []int) []int64 {
	out := make([]int64, len(hits))
	for i, row := range hits {
		out[i] = values[row]
	}
	return out
}

func (p *fetchPlan) projectHitInts(
	ctx context.Context, part *part, name string, blocks []int, reserve func(int64) error,
) ([]int64, error) {
	desc, _ := part.reader.ColumnDescByName(name)
	if desc.Const {
		out := make([]int64, len(p.hits))
		for i := range out {
			out[i] = desc.ConstInt64
		}
		return out, nil
	}
	d, release, err := openProjectionDecoder(ctx, part, p.memory, desc)
	if err != nil {
		return nil, err
	}
	if d == nil {
		if err := reserveBulkProjection(part, name, reserve); err != nil {
			return nil, err
		}
		whole, err := part.readInt64(ctx, name, nil, blocks)
		if err != nil {
			return nil, err
		}
		return compactInts(whole, p.hits), nil
	}
	defer release()
	out := make([]int64, len(p.hits))
	var scratch []int64
	err = visitProjectionBlocks(ctx, d, p.hits, func(blk, base, at int, rows []int) error {
		var err error
		scratch, err = d.DecodeInt64Into(blk, scratch[:0])
		if err != nil {
			return err
		}
		for i, row := range rows {
			out[at+i] = scratch[row-base]
		}
		return nil
	})
	return out, err
}

func (p *fetchPlan) projectHitBytes(
	ctx context.Context, part *part, name string, blocks []int, cells [][]byte, reserve func(int64) error,
) error {
	desc, _ := part.reader.ColumnDescByName(name)
	if desc.Const {
		for i := range cells {
			cells[i] = desc.ConstBytes
		}
		return nil
	}
	d, release, err := openProjectionDecoder(ctx, part, p.memory, desc)
	if err != nil {
		return err
	}
	if d == nil {
		if err := reserveBulkProjection(part, name, reserve); err != nil {
			return err
		}
		col, err := part.readDict(ctx, name, blocks)
		if err != nil {
			return err
		}
		for i, row := range p.hits {
			cells[i] = col.At(row)
		}
		return nil
	}
	defer release()
	return visitProjectionBlocks(ctx, d, p.hits, func(blk, base, at int, rows []int) error {
		granule, err := d.DecodeBytesBlock(blk)
		if err != nil {
			return err
		}
		col := granule.Column()
		var size int64
		for _, row := range rows {
			size = fetchAdd(size, int64(len(col.At(row-base))))
		}
		if size > math.MaxInt {
			return errors.New("projected byte cells exceed platform slice capacity")
		}
		if err := reserve(fetchMul(2, size)); err != nil {
			return err
		}
		// Frame views expire on the next decode. Copy hit cells into one slab per granule.
		data := make([]byte, 0, int(size))
		for i, row := range rows {
			value := col.At(row - base)
			if value == nil {
				continue
			}
			start := len(data)
			data = append(data, value...)
			cells[at+i] = data[start:len(data):len(data)]
		}
		return nil
	})
}

func openProjectionDecoder(
	ctx context.Context, part *part, memory *fetchMemory, desc block.ColumnDesc,
) (*block.Decoder, func(), error) {
	return openFetchDecoder(ctx, part, memory, desc, 0)
}

func openFetchDecoder(
	ctx context.Context, part *part, memory *fetchMemory, desc block.ColumnDesc, window int64,
) (*block.Decoder, func(), error) {
	// DecodeBytesBlock addresses fixed-row granules. Variable layouts and old columns use bulk decode.
	if desc.MaxBlockRows > 0 {
		return nil, nil, nil
	}
	steady, open, ok := part.reader.ScanBound(ctx, desc.Name, window)
	if !ok {
		return nil, nil, nil
	}
	n := fetchAdd(steady, open)
	if desc.Compress != compress.AlgorithmNone {
		n = fetchAdd(n, compress.DecodeWorkspace)
	}
	if err := memory.reserve(n); err != nil {
		return nil, nil, err
	}
	d, err := part.reader.ColumnScan(ctx, desc.Name, window)
	if err != nil {
		memory.release(n)
		return nil, nil, err
	}
	return d, func() {
		_ = d.Close()
		memory.release(n)
	}, nil
}

func reserveBulkProjection(part *part, name string, reserve func(int64) error) error {
	var size fetchDecodeSize
	if err := size.addColumn(part, name, false); err != nil {
		return err
	}
	return reserve(fetchAdd(size.resident, fetchAdd(size.sourceWide, size.workspace)))
}

func visitProjectionBlocks(
	ctx context.Context, d *block.Decoder, hits []int, visit func(blk, base, at int, rows []int) error,
) error {
	for at := 0; at < len(hits); {
		if err := ctx.Err(); err != nil {
			return err
		}
		blk, err := d.BlockForRow(hits[at])
		if err != nil {
			return err
		}
		lo, hi := d.BlockSpan(blk)
		if hits[at] < lo || hits[at] >= hi {
			return errors.Wrap(block.ErrCorrupt, "projection block does not contain matched row")
		}
		end := at + 1
		for end < len(hits) && hits[end] < hi {
			end++
		}
		if err := visit(blk, lo, at, hits[at:end]); err != nil {
			return err
		}
		at = end
	}
	return nil
}
