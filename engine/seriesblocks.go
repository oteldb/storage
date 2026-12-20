package engine

import (
	"cmp"
	"context"
	"slices"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
)

// seriesBlockReader streams a single part's matched-series samples into a merge by slicing the
// part's decoded column blocks directly — never materializing the whole column into a per-fetch
// decodedPart (the growLen RSS cliff). A series' rows lie in one or a few granule-sized blocks; each
// block is taken from the cross-fetch block cache (or decoded once into it on a miss), and the
// series' sub-range is added to the merge as a *view* into that cached block. The cached block is
// immutable and stays reachable through the merge run until collect copies the samples out, so no
// copy and no full-length buffer are needed on the fetch path.
//
// It is used only when the block cache is enabled and the part's ts/value(/sf) columns are all
// block-framed or can be synthesized from the variable chunk layout.
type seriesBlockReader struct {
	pagedColumns [3]bool
	pagedRanges  []block.MetricPageRange
	engine       *Engine
	part         *part
	blockRows    int
	geometry     *block.Decoder
	constantTime bool
	timestamp    int64

	// Per-column block decoders, built lazily on the first cache miss (so a fully-warm part reads
	// the column object not at all). One reader serves one part for one fetch and is not used
	// concurrently (prefetch warms each part on its own goroutine, the scan reads them serially).
	tsDec, valDec, sfDec *block.Decoder
	countStreaming       bool
	countCursor          chunk.TsCursor

	// Last block held per column (index + data), so consecutive matched series that fall in the same
	// block reuse it instead of re-locking the cache for every series. Series are visited in row
	// order, so a part's accesses are non-decreasing block indices and this one-entry memo hits the
	// common run. -1 ⇒ none held. tsEnt/valEnt/sfEnt are the cache entries backing the held views,
	// so the per-series pin release can keep exactly those pinned.
	tsB, valB, sfB       int
	tsHeld               []int64
	valHeld, sfHeld      []float64
	tsEnt, valEnt, sfEnt *blockEntry

	// gran is the part's per-block sample-time bounds, loaded once per reader, used to skip blocks
	// that cannot hold an in-window sample before they are read or decoded. nil ⇒ unavailable, so
	// every block the series spans is read. granLoaded separates "not yet loaded" from "unusable".
	gran       []block.Granule
	granLoaded bool

	// pins holds every cache entry this reader has taken a reference on. The reader adds the touched
	// blocks to the merge as *views*, so the entries must stay unrecycled until the fetch's collect
	// has copied the samples out — the fetch releases them per series (releaseSeriesPins) and sweeps
	// the rest at teardown (releasePins). Entries are sorted by (block, column), with one owned
	// reference per key, so a block warmed privately can be reused without decoding it again.
	pins        []*blockEntry
	decoderPins [3]*blockEntry
	metadata    [3]*block.Decoder
}

// newSeriesBlockReader returns a reader for part if it is block-sliceable (ts/value, and sf when
// present, are all block-framed) and the engine has a block cache; otherwise nil (the caller uses the
// whole-part decode path).
func (e *Engine) newSeriesBlockReader(p *part) *seriesBlockReader {
	if (e.blockCache == nil && !p.variable) || !p.blockSliceable() {
		return nil
	}

	ts, _ := p.reader.ColumnDescByName(colTs)
	return &seriesBlockReader{
		engine: e, part: p, blockRows: p.reader.Manifest().GranuleSize,
		constantTime: ts.Const, timestamp: ts.ConstInt64,
		tsB: -1, valB: -1, sfB: -1,
	}
}

// blockSliceable reports whether the part's ts and value columns — and the scale-factor column when
// present — can use the block reader. Variable layouts can synthesize constant columns.
func (p *part) blockSliceable() bool {
	if p.variable {
		if d, ok := p.reader.ColumnDescByName(colTs); !ok ||
			d.Const && p.index.seriesCount() != p.rows() {
			// A constant-time run with ties must retain its original merge grouping.
			return false
		}
		for _, name := range []string{colTs, colValue, colSF} {
			if name == colSF && !p.hasSF {
				continue
			}
			d, ok := p.reader.ColumnDescByName(name)
			if !ok || (!d.Const && d.MaxBlockRows == 0) {
				return false
			}
		}
		return true
	}

	if d, ok := p.reader.ColumnDescByName(colTs); !ok || !d.Blocked {
		return false
	}

	if d, ok := p.reader.ColumnDescByName(colValue); !ok || !d.Blocked {
		return false
	}

	if p.hasSF {
		if d, ok := p.reader.ColumnDescByName(colSF); !ok || !d.Blocked {
			return false
		}
	}

	return true
}

// addRange adds series row-range rng's in-window samples to m, slicing each spanning block straight
// from the block cache (decoding+caching a miss). The added slices are views into the immutable
// cached blocks — valid until the caller's collect copies them out.
func (r *seriesBlockReader) addRange(ctx context.Context, rng rowRange, m *sampleMerge, start, end int64) error {
	first, last, err := r.rangeBlocks(ctx, rng)
	if err != nil {
		return err
	}

	for b := first; b <= last; b++ {
		// Skip a block whose granule bounds put every one of its rows outside the window, before it
		// is fetched or decoded. A series spanning far more time than the query is otherwise read
		// whole and discarded row by row in m.add.
		if !r.chunkInWindow(ctx, b, start, end) {
			continue
		}

		tsBlk, err := r.tsBlock(ctx, b)
		if err != nil {
			return err
		}

		valBlk, err := r.valBlock(ctx, b)
		if err != nil {
			return err
		}

		blockStart, blockEnd := r.blockSpan(b)

		lo := max(rng.start, blockStart) - blockStart
		hi := min(min(rng.end, blockEnd)-blockStart, len(tsBlk))

		if lo >= hi {
			continue
		}

		var sf []float64

		if r.part.hasSF {
			sfBlk, err := r.sfBlock(ctx, b)
			if err != nil {
				return err
			}

			sf = sfBlk[lo:hi]
		}

		m.add(tsBlk[lo:hi], valBlk[lo:hi], sf, r.part.rollup, start, end)
	}

	return nil
}

// granules returns the part's per-block time bounds, loading them on first use. One load per reader
// (so one per part per fetch at most) keeps the marks read off the per-series path.
func (r *seriesBlockReader) granules(ctx context.Context) []block.Granule {
	if !r.granLoaded {
		if !r.part.variable {
			r.gran = r.engine.partGranuleTimes(ctx, r.part)
		}
		r.granLoaded = true
	}

	return r.gran
}

// warm decodes (and caches) the given blocks without slicing — the block-cache analog of the old
// whole-part prefetch, run concurrently per part so its reads/decodes overlap before the scan. The
// blocks come from [enginePlan.blocksFor], which the budget estimate has usually already computed.
func (r *seriesBlockReader) warm(ctx context.Context, blocks []int) error {
	for _, b := range blocks {
		if _, err := r.tsBlock(ctx, b); err != nil {
			return err
		}

		if _, err := r.valBlock(ctx, b); err != nil {
			return err
		}

		if r.part.hasSF {
			if _, err := r.sfBlock(ctx, b); err != nil {
				return err
			}
		}
	}

	return nil
}

// tsBlock returns block b of the timestamp column, from the held memo, the cache, or a fresh decode
// (cached). Consecutive series in the same block reuse the memo without re-locking the cache.
func (r *seriesBlockReader) tsBlock(ctx context.Context, b int) ([]int64, error) {
	if r.part.variable {
		if err := r.ensureGeometry(ctx); err != nil {
			return nil, err
		}
	}
	if b == r.tsB {
		return r.tsHeld, nil
	}

	if r.engine.blockCache == nil {
		return r.uncachedTimestampBlock(ctx, b)
	}

	at, found := r.pinIndex(b, colTsID)
	if found {
		ent := r.pins[at]
		r.tsB, r.tsHeld, r.tsEnt = b, ent.i64, ent
		return ent.i64, nil
	}

	key := blockKey{prefix: r.part.prefix, col: colTsID, blk: b}
	if ent, ok := r.engine.blockCache.get(key); ok {
		r.pins = slices.Insert(r.pins, at, ent)
		r.tsB, r.tsHeld, r.tsEnt = b, ent.i64, ent

		return ent.i64, nil
	}

	blk, err := r.readTimestampChunk(ctx, b)
	if err != nil {
		return nil, err
	}

	// Read (and memo) the canonical buffer insert returns — a concurrent decode may have won the key,
	// in which case ours was recycled and the winner's slice is the one that stays valid.
	ent := r.engine.blockCache.insert(&blockEntry{key: key, i64: blk, bytes: r.chunkCacheBytes(cap(blk))})
	r.pins = slices.Insert(r.pins, at, ent)
	r.tsB, r.tsHeld, r.tsEnt = b, ent.i64, ent

	return ent.i64, nil
}

// valBlock returns block b of the value column (memoized like tsBlock).
func (r *seriesBlockReader) valBlock(ctx context.Context, b int) ([]float64, error) {
	if b == r.valB {
		return r.valHeld, nil
	}

	blk, ent, err := r.floatBlock(ctx, &r.valDec, colValue, colValID, b)
	if err != nil {
		return nil, err
	}

	r.valB, r.valHeld, r.valEnt = b, blk, ent

	return blk, nil
}

// sfBlock returns block b of the scale-factor column (memoized like tsBlock).
func (r *seriesBlockReader) sfBlock(ctx context.Context, b int) ([]float64, error) {
	if b == r.sfB {
		return r.sfHeld, nil
	}

	blk, ent, err := r.floatBlock(ctx, &r.sfDec, colSF, colSFID, b)
	if err != nil {
		return nil, err
	}

	r.sfB, r.sfHeld, r.sfEnt = b, blk, ent

	return blk, nil
}

// floatBlock fetches block b of a float column from the cache or a fresh decode (cached), returning
// the pinned cache entry alongside the data so the caller can memoize it.
func (r *seriesBlockReader) floatBlock(
	ctx context.Context, dec **block.Decoder, name string, cid colID, b int,
) ([]float64, *blockEntry, error) {
	if r.part.variable {
		if err := r.checkColumnGeometry(ctx, name, b); err != nil {
			return nil, nil, err
		}
	}
	if r.engine.blockCache == nil {
		desc, _ := r.part.reader.ColumnDescByName(name)
		if desc.Const {
			lo, hi := r.blockSpan(b)
			out := make([]float64, hi-lo)
			for i := range out {
				out[i] = desc.ConstFloat64
			}
			return out, nil, nil
		}
		if *dec == nil {
			d, err := r.partDecoder(ctx, name)
			if err != nil {
				return nil, nil, err
			}
			*dec = d
		}
		out, err := (*dec).DecodeFloat64Into(b, nil)
		return out, nil, err
	}

	at, found := r.pinIndex(b, cid)
	if found {
		ent := r.pins[at]
		return ent.f64, ent, nil
	}

	key := blockKey{prefix: r.part.prefix, col: cid, blk: b}
	if ent, ok := r.engine.blockCache.get(key); ok {
		r.pins = slices.Insert(r.pins, at, ent)

		return ent.f64, ent, nil
	}

	blk, err := r.readFloatChunk(ctx, dec, name, b)
	if err != nil {
		return nil, nil, err
	}

	ent := r.engine.blockCache.insert(&blockEntry{key: key, f64: blk, bytes: r.chunkCacheBytes(cap(blk))})
	r.pins = slices.Insert(r.pins, at, ent)

	return ent.f64, ent, nil
}

func (r *seriesBlockReader) pinIndex(b int, col colID) (int, bool) {
	return slices.BinarySearchFunc(r.pins, blockKey{blk: b, col: col}, func(entry *blockEntry, key blockKey) int {
		if order := cmp.Compare(entry.key.blk, key.blk); order != 0 {
			return order
		}
		return cmp.Compare(entry.key.col, key.col)
	})
}

// releaseSeriesPins drops the pins taken while merging one series, keeping exactly one pin per
// currently-memoized block (its held view must stay valid for the next series). The fetch calls it
// right after collect has copied the series' samples out of the merge, so the released views are
// dead. Releasing per series — rather than only at fetch teardown — is what keeps the decode
// freelist fed: a block the byte budget evicted mid-fetch returns its buffer while the fetch is
// still running instead of holding it hostage until teardown.
func (r *seriesBlockReader) releaseSeriesPins() {
	keepTs, keepVal, keepSf := r.tsEnt, r.valEnt, r.sfEnt

	kept := r.pins[:0]

	for _, e := range r.pins {
		// Retain a single pin per live memo slot; duplicates of a memo entry (a revisited block)
		// release like any other pin, keeping the refcount balanced.
		switch e {
		case keepTs:
			keepTs = nil
			kept = append(kept, e)
		case keepVal:
			keepVal = nil
			kept = append(kept, e)
		case keepSf:
			keepSf = nil
			kept = append(kept, e)
		default:
			r.engine.blockCache.release(e)
		}
	}

	clear(r.pins[len(kept):])
	r.pins = kept
}

// releasePins drops the reader's references on every cache block it still holds (the memoized
// blocks after per-series releases, or everything when the fetch never ran collect), letting an
// evicted block's buffer return to the pool. The fetch calls it at teardown, after any views into
// these blocks are dead.
func (r *seriesBlockReader) releasePins() {
	for _, entry := range r.decoderPins {
		if entry != nil {
			r.engine.blockCache.release(entry)
		}
	}
	r.decoderPins = [3]*blockEntry{}
	r.metadata = [3]*block.Decoder{}
	r.pagedColumns = [3]bool{}
	r.pagedRanges = nil
	r.geometry = nil
	r.tsDec, r.valDec, r.sfDec = nil, nil, nil
	for _, e := range r.pins {
		r.engine.blockCache.release(e)
	}

	r.pins = r.pins[:0]
	r.tsB, r.valB, r.sfB = -1, -1, -1
	r.tsHeld, r.valHeld, r.sfHeld = nil, nil, nil
	r.tsEnt, r.valEnt, r.sfEnt = nil, nil, nil
}

// partDecoder returns a per-block decoder over the named column. It reads the column's block
// directory, not the column: a series' rows lie in one or a few granules, and the frames holding
// them are fetched as blocks are decoded. Reading the object whole here is what made a selector
// matching 16 series pay for all of them.
func (r *seriesBlockReader) partDecoder(ctx context.Context, name string) (*block.Decoder, error) {
	metadata, err := r.partGeometry(ctx, name)
	if err != nil {
		return nil, err
	}
	if cid, ok := metricNumericColumn(name); (ok && r.pagedColumns[cid]) || r.engine == nil || r.engine.blockCache == nil {
		return metadata, nil
	}
	return metadata.Clone(ctx), nil
}

func (r *seriesBlockReader) partGeometry(ctx context.Context, name string) (*block.Decoder, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cid, ok := metricNumericColumn(name)
	if !ok {
		return r.part.reader.ColumnBlocks(ctx, name)
	}
	if d := r.metadata[cid]; d != nil {
		return d, nil
	}
	if r.pagedColumns[cid] {
		d, err := r.part.reader.OpenMetricPages(ctx, name, r.pagedRanges)
		if err == nil {
			r.metadata[cid] = d
		}
		return d, err
	}
	if r.engine == nil || r.engine.blockCache == nil {
		d, err := r.part.reader.ColumnBlocks(ctx, name)
		if err == nil {
			r.metadata[cid] = d
		}
		return d, err
	}
	entry, err := r.engine.partBlockMetadata(ctx, r.part, name, cid)
	if err != nil {
		return nil, err
	}
	r.decoderPins[cid], r.metadata[cid] = entry, entry.decoder
	return entry.decoder, nil
}

func metricNumericColumn(name string) (colID, bool) {
	switch name {
	case colTs:
		return colTsID, true
	case colValue:
		return colValID, true
	case colSF:
		return colSFID, true
	default:
		return 0, false
	}
}
