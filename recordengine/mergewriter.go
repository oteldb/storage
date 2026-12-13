package recordengine

import (
	"context"
	"slices"
	"unsafe"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

// Column ordinals of a merged record part, fixed by the order [newRecordPartStreamWriter] declares
// them: the stream id, the timestamp, then the schema's int columns and its byte columns.
const (
	colStreamIdx = iota
	colTsIdx
	colSchemaIdx
)

// mergeGranuleRows is the granule a merge writes its output at, and so the step a merge checks an
// output part for sealing at: a part overshoots its bound by at most one granule. It is also the most
// rows a source run hands the merge at once.
const mergeGranuleRows = 8192

const horizontalLogByteGranuleBytes = 8 << 20

// recordPartStreamWriter writes one output part of a merge as its rows arrive: a
// [block.StreamWriter] whose compression frames go to the backend as they seal, plus the part's
// sidecars built from the same rows, O(distinct streams) for the stream-keyed ones and O(distinct
// tokens) for the blooms.
//
// Rows arrive in the part's (stream, ts) order, a run at a time; a stream may continue in the next
// part. Byte columns arrive as decoded source granules through per-source [block.Binding]s, so a row
// costs the writer a cached id rather than a hash of its value.
type recordPartStreamWriter struct {
	e      *Engine
	src    []*part
	w      *block.StreamWriter
	prefix string

	granule int
	rows    int

	// cur is the stream being appended and curRows its rows so far: the stream id column is handed
	// one run per stream, so a run split across appends is one run in the column.
	cur     chunk.U128
	curRows int
	wmarks  []watermark.Entry
	minT    int64
	maxT    int64

	// identityBytes bounds the identity object of the streams taken so far, as it is encoded;
	// idScratch is the buffer each stream's identity is measured in.
	identityBytes int64
	idScratch     []byte

	sinks                 []*columnSink
	mergedBlooms          []*bloom.Filter
	granuleBlooms         []*granuleBloomWriter
	logBloomBudgetPercent int

	// lengthCols maps byte columns to their optional part-only length column.
	lengthCols []int
	lengths    []int64
	// binds holds, per source and byte column, the binding to a table that outlives the source's
	// next decode and the one to a table that does not; each is made on the first rows it carries,
	// and bound counts them.
	binds []sourceBindings
	bound int

	// buffered is set over a backend that takes an object whole: every frame a column hands over
	// stays in RAM until the part commits.
	buffered   bool
	diskSealed bool

	// refs is the distinct side-store reference cells written, which bound the part's sidecars:
	// refCol is their byte column (-1 without a side store) and refBytes their resident size.
	refs     map[string]struct{}
	refCol   int
	refBytes int64
}

type sourceBindings struct {
	stable, framed         *block.Binding
	stableGen, framedGen   block.DictGen
	stableSide, framedSide sidecarCache
}

// newRecordPartStreamWriter starts an output part of a merge over src. coders, when non-nil, are the
// merge's compressors, which all its day writers share.
func newRecordPartStreamWriter(
	ctx context.Context, e *Engine, src []*part, coders *mergeCoders,
) (*recordPartStreamWriter, error) {
	schema := e.cfg.Schema
	opts := []block.PartOption{
		block.WithSortKey(colTs), block.WithSizingStats(), block.WithGranuleSize(e.mergeGranule),
	}

	if e.mergeFrameBytes > 0 {
		opts = append(opts, block.WithCompressBlockBytes(e.mergeFrameBytes))
	}

	if e.cfg.MergeCompression != compress.AlgorithmNone {
		opts = append(opts, block.WithCompression(e.cfg.MergeCompression),
			block.WithCompressionLevel(e.cfg.MergeCompressionLevel))
	}

	if coders != nil {
		opts = append(opts, block.WithFrameCompressors(coders.frames), block.WithCompressors(coders.objects))
	}

	w := &recordPartStreamWriter{
		e:             e,
		src:           src,
		prefix:        e.newPartPrefix(),
		granule:       e.mergeGranule,
		buffered:      !backend.StreamsWrites(e.cfg.Backend),
		sinks:         make([]*columnSink, schema.numBytes()),
		granuleBlooms: make([]*granuleBloomWriter, schema.numBytes()),
		binds:         make([]sourceBindings, len(src)*schema.numBytes()),
		refCol:        -1,
	}

	if e.cfg.SideStore != nil {
		ref, ok := schema.ref(e.cfg.SideStore.RefColumn())
		if !ok || ref.kind != KindBytes {
			return nil, errors.Errorf("side store reference column %q is not a byte column", e.cfg.SideStore.RefColumn())
		}

		w.refCol, w.refs = ref.idx, make(map[string]struct{})
	}
	w.w = block.NewStreamWriterTo(ctx, e.cfg.Backend, w.prefix, opts...)

	cols := make([]block.Column, 0, colSchemaIdx+schema.numInts()+schema.numBytes()+schema.numLengthColumns())
	cols = append(cols,
		block.Column{Name: colStream, Kind: block.KindInt128},
		block.Column{Name: colTs, Kind: block.KindInt64, Codec: chunk.CodecDoD, Block: true},
	)

	for k := range schema.intCols {
		col := schema.intColumn(k)
		cols = append(cols, block.Column{Name: col.Name, Kind: block.KindInt64, Codec: col.Codec, Block: true})
	}

	for k := range schema.byteCols {
		col := schema.byteColumn(k)
		w.sinks[k] = newColumnSink(schema, k)
		granule := newGranuleBloomWriter(col)
		var observe func(int, [][]byte, []uint64)
		var observeRaw func([]byte, []int32)
		if granule != nil {
			granule.part = w.sinks[k]
			observe = granule.observe
		} else if supportsGranuleEquality(col) && backend.StreamsWrites(e.cfg.Backend) {
			granule = &granuleBloomWriter{mode: BloomEquality, rate: 1e-3, part: w.sinks[k]}
			granule.pages = &bloomPagesWriter{backend: e.cfg.Backend, open: func() (backend.ObjectWriter, error) {
				return backend.CreateObjectDeferred(ctx, e.cfg.Backend, bloomPagesKey(w.prefix, col.Name))
			}}
			observeRaw = granule.observeRaw
		}
		w.granuleBlooms[k] = granule
		cols = append(cols, block.Column{Name: col.Name, Kind: block.KindBytes, Codec: col.Codec, Block: true,
			GranuleObserver: observe, RawGranuleObserver: observeRaw})
	}

	if schema.numLengthColumns() > 0 {
		w.lengthCols = make([]int, schema.numBytes())
		for k := range schema.byteCols {
			if name := schema.byteColumn(k).LengthColumn; name != "" {
				w.lengthCols[k] = len(cols)
				cols = append(cols, block.Column{Name: name, Kind: block.KindInt64, Codec: chunk.CodecT64, Block: true})
			}
		}
	}

	for i := range cols {
		if err := w.w.AddColumn(cols[i]); err != nil {
			w.w.Abort()

			return nil, err
		}
	}

	return w, nil
}

func (e *Engine) newHorizontalWriter(
	ctx context.Context, src []*part, coders *mergeCoders, reuse []*bloom.Filter,
) (*recordPartStreamWriter, error) {
	w, err := newRecordPartStreamWriter(ctx, e, src, coders)
	if err != nil {
		return nil, err
	}
	w.reuseBlooms(reuse)
	tier := e.logMergeTier(src)
	w.logBloomBudgetPercent = tier.BloomBudgetPercent
	for k := range e.cfg.Schema.numBytes() {
		column := e.cfg.Schema.byteColumn(k)
		var byteLimit int
		if e.hybridMerge() {
			byteLimit = e.horizontalByteGranuleBytes()
		}
		if column.Bloom == BloomFullText {
			w.configureBodyBloom(ctx, k, column.Name, tier)
			if tier.BodyChunkBytes > 0 {
				byteLimit = tier.BodyChunkBytes
			}
		}
		if byteLimit > 0 {
			col := colSchemaIdx + e.cfg.Schema.numInts() + k
			if err := w.w.BoundByteGranules(col, byteLimit); err != nil {
				w.abort()
				return nil, err
			}
		}
	}
	return w, nil
}

func (w *recordPartStreamWriter) configureBodyBloom(ctx context.Context, k int, column string, tier LogMergeTier) {
	g := w.granuleBlooms[k]
	if g == nil {
		return
	}
	switch tier.BodyBloom {
	case BodyBloomLegacy:
		return
	case BodyBloomPartOnly:
		g.partOnly = true
	case BodyBloomPaged:
		b := w.e.cfg.Backend
		if backend.IsNodeLocal(b) && backend.StreamsWrites(b) {
			g.pages = &bloomPagesWriter{backend: b, open: func() (backend.ObjectWriter, error) {
				return backend.CreateObjectDeferred(ctx, b, bloomPagesKey(w.prefix, column))
			}}
			g.rate = tier.BloomFalsePositiveRate
			if s := g.part; s == nil || s.bloom == nil && s.keys == nil {
				g.reuse = &mergeGranuleBlooms{ctx: ctx, column: column}
			}
		}
	}
}

func (e *Engine) horizontalByteGranuleBytes() int {
	if e.cfg.Signal == signal.Log.String() {
		return horizontalLogByteGranuleBytes
	}
	return verticalByteGranuleBytes
}

// appendRows starts a stream run; the remaining columns follow through appendInts and appendBytes.
func (w *recordPartStreamWriter) appendRows(u chunk.U128, ts []int64) error {
	if w.curRows == 0 || u != w.cur {
		if err := w.flushStream(); err != nil {
			return err
		}

		w.cur = u
		w.wmarks = append(w.wmarks, watermark.Entry{ID: u128ToID(u), Max: minInt64})
		w.identityBytes += w.identityBound(u128ToID(u))
	}

	if w.rows == 0 {
		w.minT, w.maxT = maxInt64, minInt64
	}

	wm := &w.wmarks[len(w.wmarks)-1]
	for _, t := range ts {
		wm.Max = max(wm.Max, t)
		w.minT, w.maxT = min(w.minT, t), max(w.maxT, t)
	}

	w.curRows += len(ts)
	w.rows += len(ts)

	return w.w.AppendInt64(colTsIdx, ts)
}

func (w *recordPartStreamWriter) flushStream() error {
	if w.curRows == 0 {
		return nil
	}

	n := w.curRows
	w.curRows = 0

	return w.w.AppendU128Run(colStreamIdx, w.cur, n)
}

func (w *recordPartStreamWriter) appendInts(k int, vals []int64) error {
	return w.w.AppendInt64(colSchemaIdx+k, vals)
}

// appendBytes appends rows [lo, hi) of g, a granule source si decoded, to byte column k. entries is
// the table g's ids index (nil when g holds a value per row), and stable says it stays intact for the
// merge rather than only until the source's next decode.
func (w *recordPartStreamWriter) appendBytes(
	si, k int, g block.DecodedGranule, entries [][]byte, stable bool, lo, hi, physicalRow int,
) error {
	b, err := w.binding(si, k, g.Table(), entries, stable)
	if err != nil {
		return err
	}

	if f := w.granuleBlooms[k]; f != nil && f.reuse != nil {
		if physicalRow >= 0 {
			f.reuse.append(w.src[si], physicalRow, hi-lo)
		} else {
			f.reuse.append(nil, 0, hi-lo)
		}
	}
	if err := b.AppendDict(g, lo, hi, nil); err != nil {
		return err
	}

	if len(w.lengthCols) > 0 && w.lengthCols[k] != 0 {
		dc := g.Column()
		w.lengths = w.lengths[:0]
		for i := lo; i < hi; i++ {
			w.lengths = append(w.lengths, int64(len(dc.At(i))))
		}
		if err := w.w.AppendInt64(w.lengthCols[k], w.lengths); err != nil {
			return err
		}
	}

	if s := w.sinks[k]; s != nil && w.granuleBlooms[k] == nil {
		sb := &w.binds[si*len(w.sinks)+k]
		cache := &sb.framedSide
		if stable {
			cache = &sb.stableSide
		}
		dc := g.Column()
		cache.add(s, &dc, lo, hi)
	}

	if k == w.refCol {
		w.addRefs(g.Column(), lo, hi)
	}

	return nil
}

func (w *recordPartStreamWriter) addRefs(dc chunk.DictColumn, lo, hi int) {
	const refEntryBytes = 48

	var last []byte

	for r := lo; r < hi; r++ {
		v := dc.At(r)
		if r > lo && slices.Equal(v, last) {
			continue
		}

		last = v

		if _, ok := w.refs[string(v)]; !ok {
			w.refs[string(v)] = struct{}{}
			w.refBytes += int64(len(v)) + refEntryBytes
		}
	}
}

func (w *recordPartStreamWriter) refCells(yield func([]byte) bool) {
	for ref := range w.refs {
		if !yield([]byte(ref)) {
			return
		}
	}
}

func (w *recordPartStreamWriter) binding(
	si, k int, gen block.DictGen, entries [][]byte, stable bool,
) (*block.Binding, error) {
	sb := &w.binds[si*len(w.sinks)+k]

	b, bound := &sb.framed, &sb.framedGen
	if stable {
		b, bound = &sb.stable, &sb.stableGen
	}

	if *b == nil {
		nb, err := w.w.Binding(colSchemaIdx + w.e.cfg.Schema.numInts() + k)
		if err != nil {
			return nil, err
		}

		*b = nb
		w.bound++
	}

	if *bound == gen {
		return *b, nil
	}

	bind := (*b).Bind
	if stable {
		bind = (*b).BindStable
	}

	if err := bind(entries, gen); err != nil {
		return nil, err
	}

	if stable {
		sb.stableSide.reset()
	} else {
		sb.framedSide.reset()
	}
	*bound = gen

	return *b, nil
}

// residentBytes is everything the writer holds in RAM: the block writer's unsealed frames, directories,
// output dictionaries, staged granules and the per-entry caches of every source binding
// ([block.StreamWriter.ResidentBytes]), plus the sidecar state — a watermark per stream, and per bloom
// or attributes column its token hashes, value dedup and keys — and, over a backend that takes objects
// whole, the frames already handed over. It is what the router sheds writers on,
// so it must not undercount: encoding bindings hold 12 B per table entry, and sidecar columns add
// a 4 B token-count cache, for each open day.
func (w *recordPartStreamWriter) residentBytes() int64 {
	const (
		wmarkBytes   = 24
		bindingBytes = 128
	)

	n := w.w.ResidentBytes() + int64(cap(w.wmarks))*wmarkBytes
	if w.buffered {
		// A buffered object grows by append, so its capacity runs up to twice what it holds.
		n += 2 * w.w.EncodedBytes()
	}

	n += int64(cap(w.binds))*int64(unsafe.Sizeof(sourceBindings{})) + int64(w.bound)*bindingBytes
	for i := range w.binds {
		n += w.binds[i].stableSide.residentBytes() + w.binds[i].framedSide.residentBytes()
	}
	n += int64(cap(w.idScratch)) + int64(cap(w.lengths))*8 + w.finishBytes()

	for _, s := range w.sinks {
		n += s.residentBytes()
	}
	for _, g := range w.granuleBlooms {
		n += g.residentBytes()
	}

	return n + w.refBytes
}

// finishBytes bounds what finishing the part allocates past what the writer holds: the block
// writer's last seals and dictionary regions ([block.StreamWriter.FinishBytes]), the stream id column
// read and decoded back as the part opens and the ranges built from it, the sidecars, the watermarks
// encoded, and the identity entries and object. The router finishes one writer at a time, and each
// charges its own finish until then, so the one under way is inside what the router counts.
func (w *recordPartStreamWriter) finishBytes() int64 {
	const (
		idBytes    = 16
		runBytes   = 24
		wmarkBytes = 24
	)

	streams := int64(len(w.wmarks))
	n := w.w.FinishBytes() + int64(w.rows)*idBytes + w.identityBytes
	n += streams * (runBytes + int64(unsafe.Sizeof(streamRange{})) + wmarkBytes + int64(unsafe.Sizeof(series.Entry{})))

	for _, s := range w.sinks {
		n += s.finishBytes()
	}
	for _, f := range w.mergedBlooms {
		if f != nil {
			n += 3 * int64(f.EncodedBytes())
		}
	}

	return n
}

// identityBound bounds what stream id adds to the identity object as it is encoded: its wire form
// in the body, in the symbol table and in the object assembled from both, and a table entry and a
// reference per symbol.
func (w *recordPartStreamWriter) identityBound(id signal.SeriesID) int64 {
	e := w.e

	e.mu.RLock()
	s, ok := e.head.series.Get(id)
	e.mu.RUnlock()

	if !ok {
		return 0
	}

	return identityBytes(s, &w.idScratch)
}

// identityBytes bounds what one stream adds to an identity object as it is encoded, measuring its
// wire form in scratch.
func identityBytes(s signal.Series, scratch *[]byte) int64 {
	const symbolBytes = 96

	*scratch = s.AppendHashInput((*scratch)[:0])
	symbols := 4 + 2*(len(s.Resource.Attributes)+len(s.Scope.Attributes)+len(s.Attributes))

	return 3*int64(len(*scratch)) + int64(symbols)*symbolBytes
}

// abort releases the part's in-flight column objects; a no-op once the part is written.
func (w *recordPartStreamWriter) abort() {
	w.w.Abort()
	w.abortBloomPages()
}

func (w *recordPartStreamWriter) abortBloomPages() {
	for _, g := range w.granuleBlooms {
		if g != nil {
			g.pages.abort()
		}
	}
}

// sealedPart is a synced private merge output. If its metadata fits the handoff budget, part
// holds its reader and indexes. Other outputs open after the merge has finished its input scan.
type sealedPart struct {
	prefix       string
	minT, maxT   int64
	rows         int
	diskSealed   bool
	part         *part
	handoffBytes int64
}

// sealedPartBytes is what a merge keeps per [sealedPart]: the struct and its prefix string.
const sealedPartBytes = int64(unsafe.Sizeof(sealedPart{})) + 64

// finish writes the part and its sidecars in the order [writePart] does. The router opens a writer
// only for rows it is about to append, so an empty one is a bug: it would burn a part id and leave an
// unreadable prefix.
func (w *recordPartStreamWriter) finish(ctx context.Context, handoffLimit int64) (_ sealedPart, err error) {
	defer w.abortBloomPages()
	if w.rows == 0 {
		w.abort()

		return sealedPart{}, errors.New("recordengine: finishing a merge output part with no rows")
	}

	e, b, prefix, schema := w.e, w.e.cfg.Backend, w.prefix, w.e.cfg.Schema

	if err := w.flushStream(); err != nil {
		w.abort()

		return sealedPart{}, err
	}

	var p *part
	defer func() {
		if err != nil && p != nil {
			p.closeReaders()
		}
	}()
	if w.handoffFits(handoffLimit) {
		p = &part{schema: schema, be: b, prefix: prefix}
	}
	if err := w.writeColumns(ctx, p); err != nil {
		return sealedPart{}, errors.Wrapf(err, "write part %q", prefix)
	}

	if err := writeIdentity(ctx, b, prefix, w.identityEntries()); err != nil {
		return sealedPart{}, err
	}

	if err := w.writeBlooms(ctx, p); err != nil {
		return sealedPart{}, err
	}
	if err := w.writeMergeGranuleBlooms(ctx); err != nil {
		return sealedPart{}, err
	}

	if err := backend.WriteDeferred(ctx, b, watermark.Key(prefix), watermark.Encode(nil, w.wmarks)); err != nil {
		return sealedPart{}, errors.Wrapf(err, "write watermark sidecar %q", prefix)
	}

	if k, ok := schema.attrsByteCol(); ok {
		keys := w.sinks[k].keys.sorted()
		if err := writeRecordKeyFooter(ctx, b, prefix, keys); err != nil {
			return sealedPart{}, err
		}
		if p != nil {
			p.recordKeys = keys
		}
	}

	if e.cfg.SideStore != nil {
		if err := e.mergeSidecars(ctx, w.src, prefix, w.refCells); err != nil {
			return sealedPart{}, err
		}
	}

	if err := backend.SyncPrefix(ctx, b, prefix); err != nil {
		return sealedPart{}, errors.Wrapf(err, "sync part %q", prefix)
	}

	sealed := sealedPart{prefix: prefix, minT: w.minT, maxT: w.maxT, rows: w.rows, diskSealed: w.diskSealed}
	if p != nil {
		if bytes := p.residentBytes(); bytes <= handoffLimit {
			sealed.part, sealed.handoffBytes = p, bytes
		} else {
			p.closeReaders()
		}
	}
	return sealed, nil
}

func (w *recordPartStreamWriter) writeMergeGranuleBlooms(ctx context.Context) error {
	percent := w.logBloomBudgetPercent
	if percent <= 0 {
		percent = 6
	}
	allowance := w.w.StoredColumnBytes() / 100 * int64(min(percent, 100))
	b := w.e.cfg.Backend
	for k, g := range w.granuleBlooms {
		column := w.e.cfg.Schema.byteColumn(k).Name
		if g != nil && g.pages != nil {
			if g.indexed && g.granules > 1 {
				if err := g.pages.finish(ctx, bloomDirectoryKey(w.prefix, column), allowance); err != nil {
					return errors.Wrapf(err, "write paged granule bloom %q", column)
				}
			}
		} else if err := g.write(ctx, b, w.prefix, column); err != nil {
			return errors.Wrapf(err, "write granule bloom %q", column)
		}
	}
	return nil
}

func (w *recordPartStreamWriter) writeBlooms(ctx context.Context, p *part) error {
	for k, s := range w.sinks {
		var filter *bloom.Filter
		if len(w.mergedBlooms) != 0 {
			filter = w.mergedBlooms[k]
		}
		if filter == nil {
			if s == nil || s.bloom == nil {
				continue
			}
			filter = s.bloom.filter()
		}

		col := w.e.cfg.Schema.byteColumn(k)
		if err := backend.WriteDeferred(ctx, w.e.cfg.Backend, partBloomKey(w.prefix, col), filter.Encode(nil)); err != nil {
			return errors.Wrapf(err, "write bloom %q", col.Name)
		}
		p.rememberBloom(col.Name, filter)
	}

	return nil
}

// handoffFits screens the ranges and sidecars before allocating metadata for an output.
// The finished part is also checked so large manifest constants cannot exceed the limit.
func (w *recordPartStreamWriter) handoffFits(limit int64) bool {
	if limit <= 0 {
		return false
	}
	estimate := partOverheadBytes + int64(len(w.wmarks))*int64(unsafe.Sizeof(streamRange{}))
	for _, sink := range w.sinks {
		estimate += sink.finishBytes() / 3
	}
	return estimate <= limit
}

func (w *recordPartStreamWriter) writeColumns(ctx context.Context, p *part) error {
	b := w.e.cfg.Backend
	if p == nil {
		return block.WriteStreamPart(ctx, b, w.prefix, w.w)
	}
	reader, err := block.WriteStreamPartWithReader(ctx, b, w.prefix, w.w, w.e.readCompressors)
	if err != nil {
		return err
	}
	p.setReader(reader)
	runs, err := w.w.U128Runs(colStreamIdx)
	if err != nil {
		return err
	}
	p.ranges = make([]streamRange, len(runs))
	row := 0
	for i, run := range runs {
		p.ranges[i] = streamRange{id: u128ToID(run.Value), rowRange: rowRange{start: row, end: row + run.Count}}
		row += run.Count
	}
	return nil
}

// identityEntries resolves the part's streams in bounded lock sections. Caller holds flushMu.
func (w *recordPartStreamWriter) identityEntries() []series.Entry {
	out := make([]series.Entry, 0, len(w.wmarks))
	ids := func(yield func(signal.SeriesID) bool) {
		for _, wm := range w.wmarks {
			if !yield(wm.ID) {
				return
			}
		}
	}
	w.e.captureIdentities(ids, func(id signal.SeriesID, view series.View, ref uint32) {
		out = append(out, series.Entry{ID: id, Series: view.At(int(ref), nil)})
	})
	return out
}
