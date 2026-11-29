package recordengine

import "context"

// readCols materializes columns for tests inspecting the contents of a part.
func (p *part) readCols(ctx context.Context, sel colSel, blocks []int) (*recordCols, error) {
	c := &recordCols{schema: p.schema, sel: sel, ints: make([][]int64, p.schema.numInts()), bytes: make([]byteCol, p.schema.numBytes())}

	var err error
	if c.ts, err = p.readInt64(ctx, colTs, nil, nil); err != nil {
		return nil, err
	}

	for k := range c.ints {
		if sel.ints[k] {
			if c.ints[k], err = p.readInt64(ctx, p.schema.intColumn(k).Name, nil, blocks); err != nil {
				return nil, err
			}
		}
	}

	for k := range c.bytes {
		if sel.bytes[k] {
			if c.bytes[k], err = p.readBytes(ctx, p.schema.byteColumn(k).Name, blocks); err != nil {
				return nil, err
			}
		}
	}

	return c, nil
}

// readBytes decodes the named byte column into the contiguous offsets+blob [byteCol] layout,
// concatenating the per-row cells (which the dictionary decoder returns as views into its shared
// entries) into one owned blob so the fetch/scan path reads cells with locality and the GC scans two
// slice headers per column instead of one per row.
func (p *part) readBytes(ctx context.Context, name string, blocks []int) (byteCol, error) {
	col, err := p.reader.Column(ctx, name)
	if err != nil {
		return byteCol{}, err
	}

	dc, err := decodeDict(col, blocks)
	if err != nil {
		return byteCol{}, err
	}

	n := dc.Len()
	out := byteCol{offsets: make([]int32, 1, n+1)}

	if blocks == nil {
		for i := range n {
			out.appendCell(dc.At(i))
		}

		return out, nil
	}

	// Only the selected granules hold values this query will read. Unselected rows still get a cell
	// — the blob is indexed by part row, and shifting it would invalidate the row ranges the fetch
	// already resolved — but an empty one, so the copy costs what the selection covers rather than
	// what the part holds. Without this the decode prunes and the materialization undoes it.
	size := p.reader.Manifest().GranuleSize
	if size <= 0 {
		for i := range n {
			out.appendCell(dc.At(i))
		}

		return out, nil
	}

	keep := make([]bool, (n+size-1)/size)
	for _, g := range blocks {
		if g >= 0 && g < len(keep) {
			keep[g] = true
		}
	}

	for i := range n {
		if keep[i/size] {
			out.appendCell(dc.At(i))
		} else {
			out.appendCell(nil)
		}
	}

	return out, nil
}
