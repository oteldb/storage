package block

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

// StreamWriter builds a part incrementally: the schema is declared up front and each column encodes
// a granule as soon as one fills, so the working set is the encoded part rather than its
// uncompressed rows. See ARCH.md ("Two writers") for what that buys and what it costs.
//
// Only encodings that restart per granule can stream: blocked [KindInt64]/[KindFloat64]/[KindBytes],
// and [KindInt128], whose RLE codec is fed runs. Output matches [PartWriter]'s byte for byte except
// for an [Column.AutoCodec] column.
//
// Constructed with [NewStreamWriter] it still accumulates the *encoded* part in memory, which caps
// the part at what the process can hold. [NewStreamWriterTo] removes that ceiling: sealed
// compression frames go to the backend as they seal, leaving only one frame per column resident.
type StreamWriter struct {
	partConfig

	encodedRun encodedRun
	cols       []*streamColumn
	marks      Marks

	// Set by NewStreamWriterTo: where a column's sealed frames go. ctx is held because rows arrive
	// through the Append methods, which take none; it spans the writer's life, which is one merge's.
	ctx          context.Context //nolint:containedctx // appends carry no ctx, and they are what writes
	b            backend.Backend
	prefix       string
	bindingNonce [16]byte

	// omitConstAt is -1 when OmitConstColumn was not called.
	omitConstAt   int
	omitConstVal  float64
	storedColumns int64
}

// NewStreamWriter returns a [StreamWriter] with the given options applied. It takes the same
// options as [NewPartWriter] and lays a part out identically.
func NewStreamWriter(opts ...PartOption) *StreamWriter {
	return &StreamWriter{
		partConfig:  newPartConfig(opts),
		ctx:         context.Background(),
		omitConstAt: -1,
	}
}

// NewStreamWriterTo returns a [StreamWriter] that hands each column's compression frames to b under
// prefix as they seal, rather than holding the encoded part until the end. Resident memory becomes
// one unsealed frame per column plus the column directories (kilobytes per column, one entry per
// granule and frame) instead of the whole part, so the part's size stops being bounded by the
// process's memory.
//
// The column objects it produces carry their directory as a footer ([ColumnDesc.Footer]) — with the
// directory leading, no byte of the object could be final until the last frame sealed. A column that
// turns out to be constant is written under neither layout: it collapses into the manifest, so it
// stays buffered until it is known non-constant (which for real data is the second row) or holds one
// frame of output, past which it streams and is discarded if it ends constant.
//
// ctx spans the writer's whole life, appends included. Nothing is stored under prefix until the
// writer finishes; a writer that will not finish must be released with [StreamWriter.Abort].
// [WriteStreamPart] must be called with the same b and prefix.
func NewStreamWriterTo(ctx context.Context, b backend.Backend, prefix string, opts ...PartOption) *StreamWriter {
	w := NewStreamWriter(opts...)
	w.ctx, w.b, w.prefix = ctx, b, prefix

	return w
}

// RequirePagedCoverage marks an indexed metric part whose coverage uses the paged format.
func (w *StreamWriter) RequirePagedCoverage() { w.pagedCoverage = true }

// RequireScaledCoverage fences readers that predate scaled watermark pages.
func (w *StreamWriter) RequireScaledCoverage() { w.scaledCoverage = true }

// RequirePackedSeriesRows marks a primary SIDX that stores page-local row offsets.
func (w *StreamWriter) RequirePackedSeriesRows() { w.packedSeriesRows = true }

// RequireMetricReferences fences readers that predate dictionary-backed metric series indexes.
func (w *StreamWriter) RequireMetricReferences(multi bool) {
	w.metricReferences, w.multiMetricDictionaries = true, multi
}

// Abort releases every object a streaming writer has under way without publishing any of them. It
// is idempotent, and a no-op on a writer that finished or never streamed, so `defer w.Abort()` is
// the correct cleanup.
func (w *StreamWriter) Abort() {
	for _, c := range w.cols {
		c.abort()
	}
}

// OmitConstColumn drops the last declared column from the part entirely if every row appended to it
// turned out to be v.
//
// It covers a column the format leaves *absent* rather than constant — the sampling weight, which a
// reader defaults to 1. A present-but-constant column is not block-framed and would drop readers
// onto the whole-part decode path. Only the last column may be omitted; dropping an earlier one
// would renumber the object keys after it.
func (w *StreamWriter) OmitConstColumn(v float64) error {
	if len(w.cols) == 0 {
		return errors.New("block: OmitConstColumn before any column was declared")
	}

	if c := w.cols[len(w.cols)-1]; c.kind != KindFloat64 {
		return errors.Errorf("block: OmitConstColumn on column %q, which is %s, not %s", c.name, c.kind, KindFloat64)
	}

	w.omitConstAt, w.omitConstVal = len(w.cols)-1, v

	return nil
}

// AddColumn declares a column; only c's schema fields are read, since rows arrive through the
// Append methods. A column's ordinal — the index those methods take — is its object key.
//
// An AutoCodec column streams under both candidate codecs and keeps the denser, so the choice is
// still made over the whole column rather than a prefix. It compares block-framed sizes where
// [PartWriter] compares whole-column ones, so the two can pick differently in a marginal case; both
// are lossless.
func (w *StreamWriter) AddColumn(c Column) error {
	if !c.Kind.valid() {
		return errors.Errorf("block: column %q has invalid kind %d", c.Name, c.Kind)
	}

	if (c.Codec == chunk.CodecFloatGroups || c.Codec == chunk.CodecAdaptiveTimestamps) && w.granuleSize > chunk.MaxFloatGroupRows {
		return errors.New("block: grouped granule exceeds row limit")
	}
	if err := c.checkFloatGroups(false); err != nil {
		return err
	}

	if err := w.checkIndependentColumn(c); err != nil {
		return err
	}

	codec := c.Codec
	if codec == chunk.CodecNone {
		codec = defaultCodec(c.Kind)
	}

	if err := c.checkStreamObserver(codec); err != nil {
		return err
	}

	if c.Block && w.granuleSize <= 0 {
		return errors.Errorf("block: column %q: granule size %d", c.Name, w.granuleSize)
	}

	alg := c.Compress
	if alg == compress.AlgorithmNone {
		alg = w.defaultComp
	}

	frames := w.frameCompressorFor(alg)
	sc := &streamColumn{
		name:    c.Name,
		kind:    c.Kind,
		codec:   codec,
		comp:    w.compressorFor(alg),
		blocked: c.Block,
		allSame: true,

		granuleSize:       w.granuleSize,
		variable:          w.independentGroups,
		sharedRows:        w.sharedRows,
		timeBounds:        w.independentGroups && c.Kind == KindInt64 && c.Name == w.sortKey,
		rawFloatGroupRows: w.rawFloatGroupRows,
	}

	switch c.Kind {
	case KindInt128:
		if c.Block {
			return errors.Errorf("block: column %q: int128 columns are not block-framed", c.Name)
		}

		if codec != chunk.CodecID128 {
			return errors.Errorf("block: column %q: codec %s invalid for kind %s", c.Name, codec, c.Kind)
		}
	case KindInt64, KindFloat64:
		if !c.Block {
			return errors.Errorf(
				"block: column %q: an unblocked %s column cannot be streamed (its codec stream "+
					"cannot resume across appends); use PartWriter", c.Name, c.Kind)
		}

		if c.AutoCodec && c.Kind == KindFloat64 && c.Codec == chunk.CodecNone {
			sc.autoCodec = true
			sc.budget = c.FloatPrecisionBits

			if sc.budget >= decimalPrecisionLossless {
				sc.budget = 0 // ≥64 bits is lossless; normalize to the lossless sentinel
			}

			sc.codec = chunk.CodecGorilla
			sc.alt = newBlockAccum(frames, w.compressBytes)
			sc.altOK = true
		}

		sc.blk = newBlockAccum(frames, w.compressBytes)
		sc.open = w.objectOpener(len(w.cols))
	case KindBytes:
		if !c.Block {
			return errors.Errorf("block: column %q: an unblocked %s column cannot be streamed; use PartWriter", c.Name, c.Kind)
		}

		if codec != chunk.CodecDict && codec != chunk.CodecBytesRaw {
			return errors.Errorf("block: column %q: codec %s invalid for kind %s", c.Name, codec, c.Kind)
		}

		sc.bytes = newStreamBytes(codec == chunk.CodecBytesRaw, c.Observer, w.dictCap, w.granuleSize)
		sc.bytes.granuleObs = c.GranuleObserver
		sc.bytes.rawGranuleObs = c.RawGranuleObserver
		sc.blk = newBlockAccum(frames, w.compressBytes)
		sc.open = w.objectOpener(len(w.cols))
	default:
		return errors.Errorf("block: column %q: kind %s is not streamable; use PartWriter", c.Name, c.Kind)
	}

	sc.setIndependentGroups(w)

	w.cols = append(w.cols, sc)

	return nil
}

// AppendFloat64Group appends rows, starting a logical group when begin is true.
func (w *StreamWriter) AppendFloat64Group(i int, vals []float64, begin bool) error {
	if err := w.flushEncodedRun(); err != nil {
		return err
	}
	c, err := w.column(i, KindFloat64)
	if err != nil {
		return err
	}
	if c.codec != chunk.CodecFloatGroups {
		return errors.New("block: column is not grouped")
	}
	if len(vals) == 0 {
		return nil
	}
	if len(c.groupStarts) == 0 {
		c.groupStarts = append(c.groupStarts, 0)
	}
	if begin && c.groupStarts[len(c.groupStarts)-1] != len(c.stageF64) {
		c.groupStarts = append(c.groupStarts, len(c.stageF64))
	}
	return c.appendFloat64(vals, w.granuleSize)
}

// AppendInt64 appends vals to the i-th column, encoding every granule they complete.
func (w *StreamWriter) AppendInt64(i int, vals []int64) error {
	if err := w.flushEncodedRun(); err != nil {
		return err
	}
	c, err := w.column(i, KindInt64)
	if err != nil {
		return err
	}

	return c.appendInt64(vals, w.granuleSize)
}

// AppendFloat64 appends vals to the i-th column, encoding every granule they complete.
func (w *StreamWriter) AppendFloat64(i int, vals []float64) error {
	if err := w.flushEncodedRun(); err != nil {
		return err
	}
	c, err := w.column(i, KindFloat64)
	if err != nil {
		return err
	}

	return c.appendFloat64(vals, w.granuleSize)
}

// AppendU128Run appends count copies of v to the i-th column as one run, which is how an id column
// streams without materializing its rows. A count ≤ 0 is a no-op.
func (w *StreamWriter) AppendU128Run(i int, v chunk.U128, count int) error {
	_, err := w.AppendU128RunView(i, v, count)
	return err
}

// AppendU128RunView appends a run and returns read-only runs, valid until the next column mutation.
func (w *StreamWriter) AppendU128RunView(i int, v chunk.U128, count int) ([]chunk.U128Run, error) {
	c, err := w.column(i, KindInt128)
	if err != nil {
		return nil, err
	}

	if count <= 0 {
		return c.runs, nil
	}

	if n := len(c.runs); n > 0 && c.runs[n-1].Value == v {
		c.runs[n-1].Count += count
	} else {
		c.runs = append(c.runs, chunk.U128Run{Value: v, Count: count})
	}
	c.rows += count
	c.raw += int64(count) * 16

	return c.runs, nil
}

// U128Runs returns read-only runs, valid until the next column mutation.
func (w *StreamWriter) U128Runs(i int) ([]chunk.U128Run, error) {
	c, err := w.column(i, KindInt128)
	if err != nil {
		return nil, err
	}
	return c.runs, nil
}

// ReserveU128Runs reserves room for n runs in the i-th column without appending rows.
func (w *StreamWriter) ReserveU128Runs(i, n int) error {
	c, err := w.column(i, KindInt128)
	if err != nil {
		return err
	}
	if n > len(c.runs) {
		c.runs = slices.Grow(c.runs, n-len(c.runs))
	}
	return nil
}

// Rows returns the row count appended to the first declared column, or 0 if none is declared.
func (w *StreamWriter) Rows() int {
	if len(w.cols) == 0 {
		return 0
	}

	return w.cols[0].rows
}

// Marks returns legacy sort-key bounds after writing; independent groups return no granules.
// Returned granules remain valid after the writer is discarded.
func (w *StreamWriter) Marks() Marks { return w.marks }

// StoredColumnBytes returns the number of column bytes in the finished part.
func (w *StreamWriter) StoredColumnBytes() int64 { return w.storedColumns }

// StreamedColumnBytes returns bytes already accepted by incremental object writers.
func (w *StreamWriter) StreamedColumnBytes() int64 {
	var bytes int64
	for _, c := range w.cols {
		if c.sealed != nil {
			bytes += c.sealed.Bytes
			continue
		}
		if c.blk != nil {
			bytes += c.blk.written
		}
		if c.alt != nil {
			bytes += c.alt.written
		}
	}
	return bytes
}

// EncodedBytes returns the compressed bytes accumulated so far, what a caller seals a part on when
// the target is a size on disk.
//
// It is a lower bound: low by at most one unsealed frame per column plus the id column's RLE stream,
// tens of KiB against a cap in the hundreds of MiB.
func (w *StreamWriter) EncodedBytes() int64 {
	var total int64

	for _, c := range w.cols {
		if c.sealed != nil {
			total += c.sealed.Bytes
			continue
		}
		if c.blk == nil {
			continue // an id column has no accumulator; its stream is built at the end
		}

		n := c.blk.bytes
		if c.autoCodec && c.altOK && c.alt.bytes < n {
			n = c.alt.bytes
		}

		total += int64(n)
	}

	return total
}

// ResidentBytes returns what the writer is holding in RAM right now: per column, the frame still
// being filled, the block directory it is building, and — for a buffered writer, or a column not yet
// proven non-constant — the frames sealed so far.
//
// It is what a caller seals a part on when the bound is memory rather than a size on disk. For a
// [NewStreamWriterTo] writer it settles at a few hundred KiB per column, plus a dictionary bytes
// column's dictionary (bounded by [WithSharedDictBytes]), and stops tracking the part;
// for a buffered one it tracks [StreamWriter.EncodedBytes] and grows without limit.
func (w *StreamWriter) ResidentBytes() int64 {
	total := w.encodedRun.residentBytes()
	for _, c := range w.cols {
		total += c.residentBytes()
	}

	return total
}

// FinishBytes bounds what the writer allocates past [StreamWriter.ResidentBytes] while it seals a
// frame or builds the part. Columns finish one at a time, so it is the largest one column's work
// drops once done — its pending frame compressed, its dictionary region (the dictionary serialized,
// compressed and framed), a buffered dictionary column no granule joined decompressed back into one
// stream and recompressed, or the id column's runs encoded — plus every buffered column's region,
// which stays with the part until it is written.
func (w *StreamWriter) FinishBytes() int64 {
	var retained, transient int64
	if w.independentGroups {
		// Buffered objects retain their directories across column finishes. Streamed
		// directories are written and released by finish; finishBytes prices their
		// serialization and compression as one column's transient workspace.
		streamed := backend.StreamsWrites(w.b)
		for _, c := range w.cols {
			if c.blk != nil && (!streamed || !c.blk.streams()) {
				n := int64(len(c.blk.gLens) + 1)
				retained += 3 * (64 + n*(4+4*binary.MaxVarintLen64))
				if c.kind == KindInt64 {
					retained += 3 * (64 + n*3*binary.MaxVarintLen64)
				}
			}
		}
	}

	for _, c := range w.cols {
		r, t := c.finishBytes()
		retained += r
		transient = max(transient, t)
	}

	return retained + transient + w.buildBytes() + w.encodedRunFinishBytes()
}

// SealColumn writes one completed column under its final ordinal and releases its
// encoder state. The part's manifest is still written by [WriteStreamPart].
// The caller owns the private prefix and must discard it if assembly fails.
func (w *StreamWriter) SealColumn(i int) error {
	if w.b == nil || i < 0 || i >= len(w.cols) || i == w.omitConstAt {
		return errors.New("block: cannot seal this column independently")
	}
	c := w.cols[i]
	if c.sealed != nil {
		return errors.New("block: column already sealed")
	}
	if err := w.flushEncodedRun(); err != nil {
		return err
	}
	sortKey := w.sortKeyIndex() == i
	desc, obj, n, err := c.finish(w.ctx, w.granuleSize, w.sizing)
	if err != nil {
		return err
	}
	if obj != nil {
		if err := backend.WriteDeferred(w.ctx, w.b, columnKey(w.prefix, i), obj); err != nil {
			return err
		}
	}
	desc.Bytes = n
	var granules []Granule
	if sortKey {
		granules = c.granules
	}
	*c = streamColumn{
		name: c.name, kind: c.kind, rows: c.rows, raw: c.raw,
		granules: granules, sealed: &desc,
	}
	return nil
}

// BoundByteGranules limits the sum of value bytes staged in a granule. A value larger
// than the limit gets its own granule. Call before appending to the column.
func (w *StreamWriter) BoundByteGranules(i, bytes int) error {
	c, err := w.column(i, KindBytes)
	if err != nil {
		return err
	}
	if w.primarySeriesIndex || w.sharedRows {
		return errors.New("block: bounded byte granules are incompatible with metric row groups")
	}
	if c.rows != 0 || bytes <= 0 || !w.sizing || w.granuleSize > chunk.MaxFloatGroupRows {
		return errors.New("block: byte granule limit requires an empty, sized column with bounded rows")
	}
	c.byteLimit = bytes
	c.variable = true
	c.setIndependentGroups(w)
	return nil
}

// objectOpener returns the factory for column i's object writer, or nil when the writer buffers.
// The id column gets none: its RLE stream is built from runs at the end and is already O(distinct
// series), not O(rows).
func (w *StreamWriter) objectOpener(i int) func() (backend.ObjectWriter, error) {
	if w.b == nil {
		return nil
	}

	return func() (backend.ObjectWriter, error) {
		return backend.CreateObjectDeferred(w.ctx, w.b, columnKey(w.prefix, i))
	}
}

// build serializes the part. Every column must have received the same number of rows, and the
// writer must not be appended to afterwards.
func (w *StreamWriter) build() (builtPart, error) {
	return w.buildInto(&StreamBuildScratch{})
}

func (w *StreamWriter) buildInto(scratch *StreamBuildScratch) (builtPart, error) {
	if err := w.flushEncodedRun(); err != nil {
		return builtPart{}, err
	}
	if len(w.cols) == 0 {
		return builtPart{}, errors.New("block: part has no columns")
	}

	rows := w.cols[0].rows
	for _, c := range w.cols[1:] {
		if c.rows != rows {
			return builtPart{}, errors.Errorf("block: column %q has %d rows, want %d", c.name, c.rows, rows)
		}
	}

	descs := scratch.growDescriptors(len(w.cols))
	objects := scratch.growObjects(len(w.cols))

	for i, c := range w.cols {
		if c.sealed != nil {
			descs[i] = *c.sealed
			continue
		}
		desc, obj, n, err := c.finish(w.ctx, w.granuleSize, w.sizing)
		if err != nil {
			return builtPart{}, errors.Wrapf(err, "column %q", c.name)
		}

		desc.Bytes = n
		descs[i], objects[i] = desc, obj
	}

	// Dropped whole, so the part looks as if the column had never been declared; always the last
	// one, so the rest keep their object keys.
	if i := w.omitConstAt; i == len(descs)-1 && descs[i].Const && descs[i].ConstFloat64 == w.omitConstVal {
		descs, objects = descs[:i], objects[:i]
	}

	if len(descs) == 0 {
		return builtPart{}, errors.New("block: part has no columns")
	}

	descs[0].PackedSeriesRows = w.packedSeriesRows
	m := Manifest{
		Version:      w.manifestVersion(descs),
		RowCount:     rows,
		GranuleSize:  w.granuleSize,
		Columns:      descs,
		Rollup:       w.rollup,
		BindingNonce: w.bindingNonce,
	}

	marks := Marks{GranuleSize: w.granuleSize}
	if idx := w.sortKeyIndex(); idx >= 0 {
		marks.Granules = w.cols[idx].granules
		m.MinTime, m.MaxTime = descs[idx].MinInt64, descs[idx].MaxInt64
	}

	scratch.marks = marks.Encode(scratch.marks[:0])
	encodedMarks := scratch.marks

	w.storedColumns = 0
	for i := range descs {
		w.storedColumns += descs[i].Bytes
	}
	m.DiskBytes = int64(len(encodedMarks)) + w.storedColumns

	// Only the columns the part keeps: an omitted const column contributes no decoded bytes to a
	// reader of this part.
	for _, c := range w.cols[:len(descs)] {
		m.RawBytes += c.raw
	}

	scratch.manifest = m.Encode(scratch.manifest[:0])
	return builtPart{objects: objects, marks: encodedMarks, manifest: scratch.manifest}, nil
}

func (w *StreamWriter) column(i int, want Kind) (*streamColumn, error) {
	if i < 0 || i >= len(w.cols) {
		return nil, errors.Errorf("block: column %d out of range [0,%d)", i, len(w.cols))
	}

	c := w.cols[i]
	if c.sealed != nil {
		return nil, errors.Errorf("block: column %q already sealed", c.name)
	}
	if c.kind != want {
		return nil, errors.Errorf("block: column %q is %s, not %s", c.name, c.kind, want)
	}

	return c, nil
}

func (w *StreamWriter) sortKeyIndex() int {
	for i, c := range w.cols {
		if w.sortKey != "" {
			if c.name == w.sortKey && c.kind == KindInt64 {
				return i
			}

			continue
		}

		if c.kind == KindInt64 {
			return i
		}
	}

	return -1
}

// WriteStreamPart serializes w and writes the part under prefix on b, in the same order and under
// the same keys as [WritePart] — manifest last, so the part becomes readable only once committed,
// and deferred, so the caller runs [backend.SyncPrefix] on prefix before anything durable names it.
//
// For a writer from [NewStreamWriterTo], b and prefix must be the ones it was given: its column
// objects commit here, and only the marks and manifest are written from memory. A failure leaves
// the part uncommitted (no manifest) but may leave column objects behind, exactly as a failure
// partway through [WritePart] does.
func WriteStreamPart(ctx context.Context, b backend.Backend, prefix string, w *StreamWriter) error {
	return WriteStreamPartWithScratch(ctx, b, prefix, w, nil)
}

// WriteStreamPartWithScratch reuses caller-owned metadata buffers while writing w.
// scratch must not be shared by concurrent writes; nil uses temporary buffers.
func WriteStreamPartWithScratch(ctx context.Context, b backend.Backend, prefix string, w *StreamWriter, scratch *StreamBuildScratch) error {
	return writeStreamPart(ctx, b, prefix, w, scratch, false, nil, nil)
}

// WriteBoundStreamPart writes a part with a unique manifest binding and builds its reader from
// the final manifest bytes. The caller must sync the part before publishing it.
func WriteBoundStreamPart(
	ctx context.Context, b backend.Backend, prefix string, w *StreamWriter, scratch *StreamBuildScratch, opts ...ReadOption,
) (*PartReader, error) {
	var reader *PartReader
	err := writeStreamPart(ctx, b, prefix, w, scratch, true, &reader, opts)
	return reader, err
}

// WriteStreamPartWithReader writes the part and returns a reader built from its finalized manifest.
// The caller must sync the part before publishing it.
func WriteStreamPartWithReader(
	ctx context.Context, b backend.Backend, prefix string, w *StreamWriter, opts ...ReadOption,
) (*PartReader, error) {
	var reader *PartReader
	err := writeStreamPart(ctx, b, prefix, w, nil, false, &reader, opts)
	return reader, err
}

func writeStreamPart(
	ctx context.Context, b backend.Backend, prefix string, w *StreamWriter, scratch *StreamBuildScratch,
	bound bool, reader **PartReader, opts []ReadOption,
) error {
	if scratch == nil {
		scratch = &StreamBuildScratch{}
	}
	defer scratch.reset()
	if w.b != nil && prefix != w.prefix {
		return errors.Errorf("block: stream writer targets prefix %q, not %q", w.prefix, prefix)
	}
	if bound {
		if _, err := rand.Read(w.bindingNonce[:]); err != nil {
			w.Abort()
			return errors.Wrap(err, "part identity nonce")
		}
	}

	built, err := w.buildInto(scratch)
	if err != nil {
		w.Abort()

		return err
	}
	var manifest Manifest
	if reader != nil {
		raw := built.manifest
		if bound {
			// The bound writer can borrow scratch that will be reused by another part.
			raw = slices.Clone(raw)
		}
		manifest, err = DecodeManifest(raw)
		if err != nil {
			w.Abort()
			return err
		}
	}

	if err := built.write(ctx, b, prefix); err != nil {
		return err
	}
	w.marks = Marks{GranuleSize: w.granuleSize}
	if idx := w.sortKeyIndex(); idx >= 0 {
		w.marks.Granules = w.cols[idx].granules
	}
	if reader != nil {
		*reader = newPartReader(b, prefix, manifest, sha256.Sum256(built.manifest), opts)
	}
	return nil
}

// streamColumn accumulates one column: the granule currently being filled, the granules already
// encoded, and the running descriptor stats.
type streamColumn struct {
	sealed      *ColumnDesc
	name        string
	kind        Kind
	codec       chunk.Codec
	comp        *compress.Compressor
	blocked     bool
	granuleSize int
	variable    bool
	byteLimit   int
	sharedRows  bool
	timeBounds  bool

	rows int
	// raw is the decoded footprint of the rows appended so far, recorded in the manifest because a
	// merge's working set is made of decoded bytes, not encoded ones.
	raw int64
	// encoded is the rows already packed into granules: the FirstRow of the next one.
	encoded int

	// alt holds the granules under the rival scaled-decimal codec for an AutoCodec column, so the
	// denser of the two can be kept without a second pass over the rows. altOK is cleared once the
	// candidate is inadmissible — a granule that fails the lossless round-trip, or a non-finite
	// value under a lossy budget.
	blk       *blockAccum
	alt       *blockAccum
	altOK     bool
	autoCodec bool
	budget    uint8

	// open creates this column's object writer; nil when the part is buffered. It is called once, at
	// the granule that proves the column non-constant — a constant column has no object at all, so
	// frames cannot be handed out before that is settled. Both accumulators get their own writer over
	// the same key: only the codec that wins commits, the loser is aborted.
	open      func() (backend.ObjectWriter, error)
	streaming bool

	stageI64               []int64
	stageF64               []float64
	groupStarts, groupEnds []int
	groupEncoder           chunk.FloatGroupEncoder
	groupCostBuf           []byte
	rawFloatGroupRows      int

	runs     []chunk.U128Run // KindInt128 only
	bytes    *streamBytes    // KindBytes only
	granules []Granule       // the marks index, built as granules are encoded

	// Running descriptor stats: the incremental form of fillInt64Stats/fillFloat64Stats.
	minI64, maxI64 int64
	minF64, maxF64 float64
	firstBits      uint64
	first          []byte // a bytes column's first value, kept while every row equals it
	allSame        bool
	sawNonFinite   bool
	haveStats      bool

	// Scratch reused across granules, so the round-trip check does not allocate per granule.
	encBuf []byte
	decBuf []float64
}

func (c *streamColumn) appendInt64(vals []int64, granuleSize int) error {
	for _, v := range vals {
		if !c.haveStats {
			c.minI64, c.maxI64, c.haveStats = v, v, true

			continue
		}

		c.minI64, c.maxI64 = min(c.minI64, v), max(c.maxI64, v)
	}

	c.stageI64 = append(c.stageI64, vals...)
	c.rows += len(vals)
	c.raw += int64(len(vals)) * 8

	// Drain by offset and compact once: a batch spanning many granules must not re-copy the staging
	// buffer per granule, nor a batch draining none copy it at all — a merge appends a few rows at a
	// time.
	off := 0
	for len(c.stageI64)-off >= granuleSize {
		if err := c.flushGranuleInt64(c.stageI64[off : off+granuleSize]); err != nil {
			return err
		}

		off += granuleSize
	}

	if off > 0 {
		c.stageI64 = append(c.stageI64[:0], c.stageI64[off:]...)
	}

	return nil
}

func (c *streamColumn) flushGranuleInt64(vals []int64) error {
	// Marks granules share the blocked columns' granule size, so the index entry falls out here
	// rather than needing a second pass over the column.
	lo, hi := vals[0], vals[0]
	for _, v := range vals[1:] {
		lo, hi = min(lo, v), max(hi, v)
	}

	if !c.variable {
		c.granules = append(c.granules, Granule{FirstRow: c.encoded, MinKey: lo, MaxKey: hi})
	}
	if c.timeBounds {
		c.blk.minKeys = append(c.blk.minKeys, lo)
		c.blk.maxKeys = append(c.blk.maxKeys, hi)
	}
	c.encoded += len(vals)

	if err := c.blk.addGranule(func(dst []byte) ([]byte, error) {
		return appendInt64Granule(dst, c.codec, vals)
	}); err != nil {
		return err
	}

	if err := c.sealChunk(len(vals)); err != nil {
		return err
	}
	return c.maybeAttach()
}

func (c *streamColumn) appendFloat64(vals []float64, granuleSize int) error {
	for _, v := range vals {
		c.trackFloat(v)
	}

	c.stageF64 = append(c.stageF64, vals...)
	c.rows += len(vals)
	c.raw += int64(len(vals)) * 8

	off := 0
	for len(c.stageF64)-off >= granuleSize {
		if err := c.flushGranuleFloat64(c.stageF64[off:off+granuleSize], off); err != nil {
			return err
		}

		off += granuleSize
	}

	if off > 0 {
		c.stageF64 = append(c.stageF64[:0], c.stageF64[off:]...)
		if c.codec == chunk.CodecFloatGroups {
			first, _ := slices.BinarySearch(c.groupStarts, off)
			c.groupStarts = append(c.groupStarts[:0], c.groupStarts[first:]...)
			for i := range c.groupStarts {
				c.groupStarts[i] -= off
			}
			if len(c.stageF64) == 0 {
				c.groupStarts = c.groupStarts[:0]
			} else if len(c.groupStarts) == 0 || c.groupStarts[0] != 0 {
				c.groupStarts = append(c.groupStarts, 0)
				copy(c.groupStarts[1:], c.groupStarts[:len(c.groupStarts)-1])
				c.groupStarts[0] = 0
			}
		}
	}

	return nil
}

// trackFloat folds one value into the running descriptor stats.
func (c *streamColumn) trackFloat(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		c.sawNonFinite = true
	}

	valueBits := math.Float64bits(v)

	if !c.haveStats {
		c.minF64, c.maxF64, c.firstBits, c.haveStats = v, v, valueBits, true

		return
	}

	if valueBits != c.firstBits {
		c.allSame = false
	}

	if math.IsNaN(v) {
		return // min/max ignore NaN, matching fillFloat64Stats
	}

	if math.IsNaN(c.minF64) || v < c.minF64 {
		c.minF64 = v
	}

	if math.IsNaN(c.maxF64) || v > c.maxF64 {
		c.maxF64 = v
	}
}

func (c *streamColumn) flushGranuleFloat64(vals []float64, offset int) error {
	if c.codec == chunk.CodecFloatGroups {
		c.groupEnds = c.groupEnds[:0]
		for _, start := range c.groupStarts {
			if start > offset && start < offset+len(vals) {
				c.groupEnds = append(c.groupEnds, start-offset)
			}
		}
		c.groupEnds = append(c.groupEnds, len(vals))
		if err := c.blk.addGranule(func(dst []byte) ([]byte, error) {
			if c.variable && len(vals) <= c.rawFloatGroupRows {
				return c.groupEncoder.EncodeGroupWithCost(dst, vals, nil)
			}
			if c.variable && c.comp.Algorithm() != compress.AlgorithmNone {
				return c.groupEncoder.EncodeGroupWithCost(dst, vals, c.groupCost)
			}
			return c.groupEncoder.Encode(dst, vals, c.groupEnds)
		}); err != nil {
			return err
		}
		if err := c.sealChunk(len(vals)); err != nil {
			return err
		}
		return c.maybeAttach()
	}

	if err := c.blk.addGranule(func(dst []byte) ([]byte, error) {
		return appendFloat64Granule(dst, c.codec, c.budget, vals)
	}); err != nil {
		return err
	}

	if c.alt == nil || !c.altOK {
		if err := c.sealChunk(len(vals)); err != nil {
			return err
		}
		return c.maybeAttach()
	}

	if err := c.alt.addGranule(func(dst []byte) ([]byte, error) {
		return appendFloat64Granule(dst, chunk.CodecDecimal, c.budget, vals)
	}); err != nil {
		return err
	}

	// One granule the decimal codec cannot reproduce disqualifies it for the whole column, matching
	// the whole-column round-trip guard.
	if c.budget == 0 && !c.decimalGranuleRoundTrips(vals) {
		c.disableAlt()
	}

	if err := c.sealChunk(len(vals)); err != nil {
		return err
	}
	return c.maybeAttach()
}

// disableAlt retires the rival scaled-decimal candidate, releasing what it accumulated: its frames
// are dead weight the moment it is inadmissible, and on a streamed column its object writer would
// otherwise hold a temp file open for the rest of the merge.
func (c *streamColumn) disableAlt() {
	if !c.altOK {
		return
	}

	c.altOK = false

	if c.alt != nil {
		c.alt.discard()
	}
}

// maybeAttach hands the column's accumulators their object writers the first time the rows prove it
// non-constant, or once its retained output reaches [streamColumn.constRetainBytes]. Before that the
// frames stay in memory: a constant column collapses into the manifest and has no object, so one
// attached early is aborted at the end, costing one wasted object write.
func (c *streamColumn) maybeAttach() error {
	if c.open == nil || c.streaming || (!c.knownNonConst() && c.retained() < c.constRetainBytes()) {
		return nil
	}

	c.streaming = true

	if err := c.blk.attach(c.open); err != nil {
		return err
	}

	if c.alt != nil && c.altOK {
		return c.alt.attach(c.open)
	}

	return nil
}

// constRetainBytes bounds the sealed output a column not yet known non-constant holds: one frame.
// A constant stream compresses to almost nothing, so this covers a very long constant prefix.
func (c *streamColumn) constRetainBytes() int { return c.blk.compressBytes }

func (c *streamColumn) retained() int {
	n := c.blk.bytes
	if c.alt != nil && c.altOK {
		n += c.alt.bytes
	}

	return n
}

// knownNonConst reports whether the rows appended so far already rule out the constant collapse that
// [streamColumn.finish] applies. It is monotone: once two values differ, no later row can restore
// the column to constant.
func (c *streamColumn) knownNonConst() bool {
	if !c.haveStats {
		return false
	}

	switch c.kind {
	case KindInt64:
		return c.minI64 != c.maxI64
	case KindFloat64, KindBytes:
		return !c.allSame
	case KindInt128:
		return false
	default:
		return false
	}
}

// residentBytes is the column's share of [StreamWriter.ResidentBytes]: its staging rows, its
// accumulators, its marks granules, and — for the id column — its run list, which is O(distinct
// series) and the one term a streamed part cannot shed.
func (c *streamColumn) residentBytes() int64 {
	const (
		runBytes     = 24 // chunk.U128Run: a 16-byte value and a count
		granuleBytes = 24 // Granule: FirstRow and the key range
	)

	total := int64(cap(c.stageI64))*8 + int64(cap(c.stageF64))*8
	if c.sealed != nil {
		total += int64(cap(c.sealed.ConstBytes))
	}
	total += int64(cap(c.runs)) * runBytes
	total += int64(cap(c.granules)) * granuleBytes
	total += c.blk.residentBytes() + c.alt.residentBytes() + c.bytes.residentBytes()
	total += int64(cap(c.first))
	total += int64(cap(c.groupStarts)+cap(c.groupEnds))*8 + c.groupEncoder.ResidentBytes() + int64(cap(c.groupCostBuf))

	return total
}

func (c *streamColumn) finishBytes() (retained, transient int64) {
	const runBytes = 24

	transient = max(c.blk.sealBytes(), c.alt.sealBytes())
	if c.variable && c.blk != nil {
		n := c.blk.finishDirectoryBytes(c.timeBounds)
		if c.alt != nil && c.altOK {
			n = max(n, c.alt.finishDirectoryBytes(c.timeBounds))
		}
		transient = max(transient, 2*n+c.blk.dirComp.CompressTransient(int(n), false)+c.blk.dirComp.EncodeWorkspace())
	}
	if c.codec == chunk.CodecFloatGroups {
		transient = max(transient, int64(len(c.stageF64))*64)
	}

	if len(c.runs) > 0 && c.comp != nil {
		raw := len(c.runs) * runBytes
		transient = max(transient, int64(raw)+c.comp.CompressTransient(raw, false))
		// The ID object remains in buildInto's objects while numeric columns finish.
		retained = 2 * int64(c.comp.CompressBound(raw)+objectCRCBytes)
	}

	bc := c.bytes
	if bc == nil || c.blk == nil || bc.d == nil {
		return retained, transient
	}

	buffered := !c.blk.streams()

	switch {
	case len(bc.d.entries) > 0:
		// The dictionary serialized, and the region buffer it compresses into ([dictRegion]).
		region := int64(c.comp.CompressBound(int(bc.d.raw))) + 2*binary.MaxVarintLen64 + objectCRCBytes
		transient = max(transient, bc.d.raw+region+c.comp.CompressTransient(int(bc.d.raw), true))

		if buffered {
			retained = region
		}
	case buffered:
		raw := int64(cap(c.blk.pending)) + c.blk.sealedRaw

		transient = max(transient, raw+c.comp.CompressTransient(int(raw), false))
	}

	return retained, transient
}

// abort releases the column's in-flight object writers without publishing them.
func (c *streamColumn) abort() {
	if c.blk != nil {
		c.blk.discard()
	}

	if c.alt != nil {
		c.alt.discard()
	}

	if c.bytes != nil && !c.bytes.finished {
		c.bytes.release()
	}
}

// decimalGranuleRoundTrips re-encodes into scratch rather than reading back the granule just
// packed, which may already have been compressed into a sealed frame.
func (c *streamColumn) decimalGranuleRoundTrips(vals []float64) bool {
	var err error
	if c.encBuf, err = appendFloat64Granule(c.encBuf[:0], chunk.CodecDecimal, 0, vals); err != nil {
		return false
	}

	got, _, err := chunk.DecodeFloatsDecimal(c.decBuf[:0], c.encBuf)
	if err != nil || len(got) != len(vals) {
		return false
	}

	c.decBuf = got

	for i := range vals {
		if got[i] != vals[i] {
			return false
		}
	}

	return true
}

// finish encodes the trailing partial granule and returns the column's descriptor, its object, and
// the object's byte size. A streamed column commits its object to the backend here and returns a nil
// one — the size is what the caller needs, since the bytes are already gone.
func (c *streamColumn) finish(ctx context.Context, granuleSize int, sizing bool) (ColumnDesc, []byte, int64, error) {
	desc := ColumnDesc{Name: c.name, Kind: c.kind, Codec: c.codec, Compress: c.comp.Algorithm(), Checked: true}
	if desc.Compress != compress.AlgorithmNone {
		desc.Level = c.comp.Level()
	}

	if c.kind == KindInt128 {
		// No stats and never constant-collapsed: the RLE codec already shrinks a single-id column
		// to a handful of bytes.
		desc, obj := unframedColumn(desc, c.comp, chunk.EncodeU128Runs(nil, c.runs), sizing)

		return desc, obj, int64(len(obj)), nil
	}

	if len(c.stageI64) > 0 {
		if err := c.flushGranuleInt64(c.stageI64); err != nil {
			return ColumnDesc{}, nil, 0, err
		}

		c.stageI64 = c.stageI64[:0]
	}

	if len(c.stageF64) > 0 {
		if err := c.flushGranuleFloat64(c.stageF64, 0); err != nil {
			return ColumnDesc{}, nil, 0, err
		}

		c.stageF64 = c.stageF64[:0]
	}

	if c.bytes != nil {
		if err := c.flushBytes(); err != nil {
			return ColumnDesc{}, nil, 0, err
		}
	}

	switch c.kind {
	case KindInt64:
		if c.haveStats {
			desc.MinInt64, desc.MaxInt64 = c.minI64, c.maxI64
			if c.minI64 == c.maxI64 {
				desc.Const, desc.ConstInt64 = true, c.minI64
			}
		}
	case KindFloat64:
		c.fillFloatDesc(&desc)
	case KindBytes:
		if c.haveStats && c.allSame {
			desc.Const, desc.ConstBytes = true, c.first
		}
	case KindInt128:
		// Unreachable: returned above.
	}

	if desc.Const {
		c.abort()

		return desc, nil, 0, nil
	}

	if c.bytes != nil {
		if !c.bytes.raw {
			return c.finishDict(ctx, desc, granuleSize, sizing)
		}

		c.bytes.release()
	}

	c.setChunkLayout(&desc, granuleSize)

	acc, loser := c.blk, c.alt
	if c.autoCodec && c.altOK && c.alt.bytes < c.blk.bytes {
		desc.Codec, acc, loser = chunk.CodecDecimal, c.alt, c.blk
	}

	if loser != nil {
		loser.discard()
	}

	if c.autoCodec {
		desc.FloatPrecisionBits = c.budget
	}

	desc.Footer = acc.streams()
	acc.compactDir = sizing

	obj, n, err := acc.finish(ctx, granuleSize, nil)
	if err != nil {
		return ColumnDesc{}, nil, 0, err
	}

	desc.CompactDir, desc.PagedDir = acc.packedDir, acc.pagedDir
	if sizing {
		desc.HasSizing, desc.Sizing = true, acc.sizing()
	}

	return desc, obj, n, nil
}

// fillFloatDesc is the incremental form of [fillFloat64Stats], down to its NaN handling: an
// all-same column is its own min and max and collapses to a constant; an all-NaN one falls back to
// the first value, having no meaningful range.
func (c *streamColumn) fillFloatDesc(desc *ColumnDesc) {
	if !c.haveStats {
		return
	}

	first := math.Float64frombits(c.firstBits)

	if c.allSame {
		desc.MinFloat64, desc.MaxFloat64 = first, first
		desc.Const, desc.ConstFloat64 = true, first

		return
	}

	if math.IsNaN(c.minF64) || math.IsNaN(c.maxF64) {
		c.minF64, c.maxF64 = first, first
	}

	desc.MinFloat64, desc.MaxFloat64 = c.minF64, c.maxF64

	// The lossy scaled-decimal codec cannot represent NaN/±Inf.
	if c.budget != 0 && c.sawNonFinite {
		c.disableAlt()
	}
}

func appendInt64Granule(dst []byte, codec chunk.Codec, vals []int64) ([]byte, error) {
	switch codec {
	case chunk.CodecDoD:
		return chunk.EncodeTimestamps(dst, vals), nil
	case chunk.CodecDoDScaled:
		return chunk.EncodeTimestampsScaled(dst, vals), nil
	case chunk.CodecAdaptiveTimestamps:
		return chunk.EncodeTimestampsAdaptive(dst, vals)
	case chunk.CodecT64:
		return chunk.EncodeIntsT64(dst, vals), nil
	default:
		return nil, errors.Errorf("block: codec %s for kind %s is not blockable", codec, KindInt64)
	}
}

func appendFloat64Granule(dst []byte, codec chunk.Codec, budget uint8, vals []float64) ([]byte, error) {
	switch codec {
	case chunk.CodecGorilla:
		return chunk.EncodeFloats(dst, vals), nil
	case chunk.CodecDecimal:
		return chunk.EncodeFloatsDecimal(dst, vals, decimalPrecision(budget)), nil
	default:
		return nil, errors.Errorf("block: codec %s for kind %s is not blockable", codec, KindFloat64)
	}
}

// blockAccum is the streaming form of [encodeBlocked], emitting the identical layout: granules are
// packed into compression frames of at least compressBytes and each frame is compressed as it
// seals, so only the frame being filled is held uncompressed.
//
// With a sink attached ([blockAccum.attach]) a sealed frame is handed to the backend instead of
// retained, and the directory — which then cannot lead the frames, since it is only complete once
// they all are — is written after them as a footer. Either way the directory itself stays in memory:
// it is two integers per frame and one per granule, kilobytes against a column of hundreds of MiB.
type blockAccum struct {
	compactDir, packedDir  bool
	pagedDir, pagedNumeric bool
	comp                   *compress.Compressor
	dirComp                *compress.Compressor
	compressBytes          int

	frames                     [][]byte // retained frames; empty once a sink is attached
	frameDir                   []byte
	frameCount                 int
	maxFrameBytes, maxFrameRaw int
	sealedRaw                  int64
	variable                   bool
	timeBounds                 bool
	minKeys, maxKeys           []int64
	chunkRows                  []int
	gLens                      []int // per-granule stream length within its frame
	pending                    []byte
	packed                     []byte
	inFrame                    int
	bytes                      int // compressed bytes sealed so far, the size the codec choice compares on
	dirLen                     int // the directory's encoded length, once finished
	directoryTracked           bool
	granuleWireBytes           int64
	chunkWireBytes             int64

	sink    backend.ObjectWriter
	written int64 // bytes handed to the sink
}

func newBlockAccum(comp *compress.Compressor, compressBytes int) *blockAccum {
	if compressBytes <= 0 {
		compressBytes = defaultCompressBlockBytes
	}

	return &blockAccum{comp: comp, compressBytes: compressBytes, directoryTracked: true}
}

// streams reports whether the accumulator drains to a sink rather than retaining its frames.
func (a *blockAccum) streams() bool { return a.sink != nil }

// residentBytes is what the accumulator holds: the frame being filled, the directory, and any frames
// it has not handed to a sink. A nil accumulator (a column with no rival codec) holds nothing.
func (a *blockAccum) residentBytes() int64 {
	if a == nil {
		return 0
	}

	// Frame records are already encoded; granule lengths and bounds remain numeric.
	slots := cap(a.gLens) + cap(a.chunkRows)
	slots += cap(a.minKeys) + cap(a.maxKeys)
	dir := int64(slots)*8 + int64(cap(a.frameDir))

	resident := int64(cap(a.pending)+cap(a.packed)) + dir + int64(cap(a.frames))*8
	if a.sink == nil {
		resident += int64(a.bytes)
	}

	return resident
}

// sealBytes is what compressing the pending frame allocates for its output.
func (a *blockAccum) sealBytes() int64 {
	if a == nil || a.comp == nil {
		return 0
	}

	return a.comp.CompressTransient(cap(a.pending), a.sink != nil && cap(a.packed) >= a.comp.CompressBound(cap(a.pending)))
}

// attach opens the accumulator's object writer and drains everything sealed so far into it, so the
// frames that predate the attach are not held any longer than the ones after it.
func (a *blockAccum) attach(open func() (backend.ObjectWriter, error)) error {
	w, err := open()
	if err != nil {
		return errors.Wrap(err, "create column object")
	}

	a.sink = w

	for i, f := range a.frames {
		if err := a.emit(f); err != nil {
			return err
		}

		a.frames[i] = nil
	}

	a.frames = nil

	return nil
}

// discard releases the accumulator: its retained frames, and its object writer if one is open and
// uncommitted. Used for the losing codec candidate and for an abandoned part.
func (a *blockAccum) discard() {
	if a == nil {
		return
	}

	if a.sink != nil {
		a.sink.Abort()
		a.sink = nil
	}

	a.frames, a.pending, a.packed = nil, nil, nil
}

// addGranule appends one granule's codec stream, produced by enc onto the pending frame buffer, and
// seals the frame once it holds enough bytes.
func (a *blockAccum) addGranule(enc func([]byte) ([]byte, error)) error {
	before := len(a.pending)

	out, err := enc(a.pending)
	if err != nil {
		return err
	}

	a.pending = out
	length := len(a.pending) - before
	a.gLens = append(a.gLens, length)
	a.granuleWireBytes += directoryUvarintBytes(uint64(length))
	a.inFrame++

	if len(a.pending) >= a.compressBytes {
		return a.seal()
	}

	return nil
}

func (a *blockAccum) seal() error {
	if a.inFrame == 0 {
		return nil
	}

	var dst []byte
	if a.sink != nil {
		a.packed = slices.Grow(a.packed[:0], a.comp.CompressBound(len(a.pending)))
		dst = a.packed[:0]
	}
	f := a.comp.Compress(dst, a.pending)

	a.frameDir = appendFrameMetadata(a.frameDir, a.inFrame, len(f), crc32.Checksum(f, castagnoli))
	a.frameCount++
	a.maxFrameBytes = max(a.maxFrameBytes, len(f))
	a.maxFrameRaw = max(a.maxFrameRaw, len(a.pending))
	a.sealedRaw += int64(len(a.pending))
	a.bytes += len(f)
	a.pending, a.inFrame = a.pending[:0], 0

	if a.sink == nil {
		a.frames = append(a.frames, f)

		return nil
	}

	a.packed = f[:0]
	return a.emit(f)
}

func (a *blockAccum) emit(f []byte) error {
	n, err := a.sink.Write(f)
	a.written += int64(n)

	if err != nil {
		return errors.Wrap(err, "write column frame")
	}

	return nil
}

// finish seals the trailing frame and completes the column object: serialized into one buffer under
// the directory-first layout, or written to the sink as a footer under the streaming one. A
// dictionary region selects the trailer layout under both. It returns the object (nil when it went
// to the sink) and its byte size.
func (a *blockAccum) finish(ctx context.Context, blockRows int, region []byte) ([]byte, int64, error) {
	if err := a.seal(); err != nil {
		return nil, 0, err
	}

	if a.sink != nil {
		if a.usePagedDirectory(blockRows, region) {
			n, err := a.finishPagedDirectory(ctx, blockRows)
			return nil, n, err
		}
		dir := a.encodeDir(blockRows)
		a.dirLen = len(dir)

		n, err := a.finishStreamed(ctx, region, dir)

		return nil, n, err
	}

	obj := a.finishBuffered(blockRows, region)

	return obj, int64(len(obj)), nil
}

// finishBuffered serializes a sealed, unsunk accumulator's object: the directory leading the frames,
// or — given a dictionary region — the trailer layout [frames][region][directory][u32le dirLen].
//
// Allocated to the exact final size and drained frame by frame. On a merged part's column this
// buffer is hundreds of MiB: appending into a growing one would transiently hold two copies of it,
// and keeping the frames alive past their copy a third.
func (a *blockAccum) finishBuffered(blockRows int, region []byte) []byte {
	dir := a.encodeDir(blockRows)
	a.dirLen = len(dir)

	size := len(dir) + a.bytes
	if region != nil {
		size += len(region) + footerLenBytes
	}

	dst := make([]byte, 0, size)
	if region == nil {
		dst = append(dst, dir...)
	}

	for i, f := range a.frames {
		dst = append(dst, f...)
		a.frames[i] = nil
	}

	if region != nil {
		dst = append(dst, region...)
		dst = append(dst, dir...)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(dir)))
	}

	a.pending = nil

	return dst
}

// sizing is the finished column's [ColumnSizing].
func (a *blockAccum) sizing() ColumnSizing {
	s := ColumnSizing{DirLen: int64(a.dirLen), NumGranules: int64(len(a.gLens)), NumFrames: int64(a.frameCount)}

	s.MaxFrameBytes, s.MaxFrameRaw = int64(a.maxFrameBytes), int64(a.maxFrameRaw)

	for _, n := range a.gLens {
		s.MaxGranuleRaw = max(s.MaxGranuleRaw, int64(n))
		s.StreamRaw += int64(n)
	}

	return s
}

// finishStreamed writes the region, if any, and the directory after the frames, closes the
// directory with its own little-endian length so a reader can find its start from the object's end,
// and commits.
func (a *blockAccum) finishStreamed(ctx context.Context, region, dir []byte) (int64, error) {
	if region != nil {
		if err := a.emit(region); err != nil {
			return 0, err
		}
	}

	dir = binary.LittleEndian.AppendUint32(dir, uint32(len(dir)))

	if err := a.emit(dir); err != nil {
		return 0, err
	}

	n := a.written

	sink := a.sink
	a.sink, a.pending, a.packed = nil, nil, nil

	if err := sink.Commit(ctx); err != nil {
		return 0, errors.Wrap(err, "commit column object")
	}

	return n, nil
}

func directoryUvarintBytes(value uint64) int64 {
	return int64((bits.Len64(value|1) + 6) / 7)
}

func directoryVarintBytes(value int64) int64 {
	encoded := uint64(value) << 1
	if value < 0 {
		encoded = ^encoded
	}
	return directoryUvarintBytes(encoded)
}

func (a *blockAccum) rawDirectoryBytes(blockRows int) int64 {
	n := directoryUvarintBytes(uint64(len(a.gLens))) + directoryUvarintBytes(uint64(blockRows))
	n += directoryUvarintBytes(uint64(a.frameCount)) + dirCRCBytes + int64(len(a.frameDir)) + a.granuleWireBytes
	if a.variable {
		n += a.chunkWireBytes
	}
	return n
}

func (a *blockAccum) finishDirectoryBytes(timeBounds bool) int64 {
	if !a.directoryTracked {
		sizing := ColumnSizing{NumFrames: int64(a.frameCount + 1), NumGranules: int64(len(a.gLens) + 1)}
		return compactDirBound(sizing, timeBounds)
	}
	known := int64(len(a.frameDir)) + a.granuleWireBytes + a.chunkWireBytes
	// Staged rows and an encoded run can add final chunks; only their unknown fields need worst-case widths.
	pendingChunk := int64(4*binary.MaxVarintLen64 + dirCRCBytes)
	if timeBounds {
		pendingChunk += 2 * binary.MaxVarintLen64
	}
	n := known + 3*binary.MaxVarintLen64 + dirCRCBytes + footerLenBytes + 2*pendingChunk
	if a.pagedNumeric && a.sink != nil && a.frameCount+2 > metricPageChunks {
		n += metricTableBytes(int64(a.frameCount)+2) + 2*compactDirBound(
			ColumnSizing{NumGranules: metricPageChunks, NumFrames: metricPageChunks}, timeBounds)
	}
	return n
}

// encodeDir serializes the frame/granule directory, the same bytes under both layouts.
func (a *blockAccum) encodeDir(blockRows int) []byte {
	dir := a.appendRawDir(nil, blockRows)
	a.packedDir = false
	if a.variable && a.compactDir {
		packed := packCompactDir(nil, dir, a.dirComp)
		if len(packed) < len(dir) {
			a.packedDir = true
			return packed
		}
	}
	return dir
}

func (a *blockAccum) appendRawDir(dir []byte, blockRows int) []byte {
	if a.directoryTracked {
		if n := int(a.rawDirectoryBytes(blockRows)); cap(dir)-len(dir) < n {
			dir = append(make([]byte, 0, len(dir)+n), dir...)
		}
	}
	dir = binary.AppendUvarint(dir, uint64(len(a.gLens)))
	dir = binary.AppendUvarint(dir, uint64(blockRows))
	dir = binary.AppendUvarint(dir, uint64(a.frameCount))

	dir = append(dir, a.frameDir...)

	for _, l := range a.gLens {
		dir = binary.AppendUvarint(dir, uint64(l))
	}

	if a.variable {
		var previous int64
		for i, n := range a.chunkRows {
			dir = binary.AppendUvarint(dir, uint64(n))
			if a.timeBounds {
				dir = binary.AppendVarint(dir, a.minKeys[i]-previous)
				dir = binary.AppendVarint(dir, a.maxKeys[i]-a.minKeys[i])
				previous = a.minKeys[i]
			}
		}
	}
	dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum(dir, castagnoli))
	return dir
}

func (c *streamColumn) groupCost(data []byte) int {
	c.groupCostBuf = c.blk.comp.Compress(c.groupCostBuf[:0], data)
	return len(c.groupCostBuf)
}
