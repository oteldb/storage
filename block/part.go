package block

import (
	"context"
	"crypto/sha256"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/readerpool"
)

// defaultGranuleSize is the sparse-index granularity in rows (ClickHouse default;
// _ref/docs/storage-engine.md §2). Overridable via [WithGranuleSize].
const defaultGranuleSize = 8192

// A part is stored as a set of backend objects under one key prefix (DESIGN.md §14 M1):
//
//	{prefix}/manifest   the schema + stats, written LAST (the commit point)
//	{prefix}/marks      the sparse granule index
//	{prefix}/c/{i}      column i's stream (absent for a constant-collapsed column)
func manifestKey(prefix string) string { return prefix + "/manifest" }
func marksKey(prefix string) string    { return prefix + "/marks" }
func columnKey(prefix string, i int) string {
	return prefix + "/c/" + strconv.Itoa(i)
}

// partConfig is the layout configuration a [PartOption] sets. It is shared by the batch
// [PartWriter] and the incremental [StreamWriter] so both accept the same options and lay a part
// out identically.
type partConfig struct {
	sortKey                 string
	granuleSize             int
	compressBytes           int
	defaultComp             compress.Algorithm
	level                   compress.Level
	dictCap                 int64
	sizing                  bool
	independentGroups       bool
	sharedRows              bool
	rawFloatGroupRows       int
	primarySeriesIndex      bool
	assignedMetricIDs       bool
	metricReferences        bool
	multiMetricDictionaries bool
	pagedCoverage           bool
	scaledCoverage          bool
	packedSeriesRows        bool
	rollup                  *Rollup

	// given are compressors the caller hands in to share across writers; comps is what this writer
	// compresses through, per algorithm. givenFrames are the ones a [StreamWriter] compresses its
	// frames through instead.
	given       []*compress.Compressor
	comps       map[compress.Algorithm]*compress.Compressor
	givenFrames []*compress.Compressor
}

func newPartConfig(opts []PartOption) partConfig {
	c := partConfig{
		granuleSize:   defaultGranuleSize,
		compressBytes: defaultCompressBlockBytes,
		level:         compress.LevelDefault,
		dictCap:       defaultSharedDictBytes,
	}
	for _, opt := range opts {
		opt(&c)
	}

	return c
}

// PartWriter accumulates columns and serializes them into a part's objects. Columns are
// added in order; their ordinal is their object key. The sort-key column (timestamp for
// metrics) drives the marks index and the manifest time range.
type PartWriter struct {
	partConfig

	columns  []Column
	rows     int
	haveRows bool
}

// PartOption configures a [PartWriter] or a [StreamWriter].
type PartOption func(*partConfig)

// WithPrimarySeriesIndex uses a manifest version that requires a separate series index.
func WithPrimarySeriesIndex() PartOption {
	return func(c *partConfig) { c.primarySeriesIndex = true }
}

// WithAssignedMetricIDs requires an index of stable 64-bit metric IDs.
func WithAssignedMetricIDs() PartOption {
	return func(c *partConfig) {
		c.primarySeriesIndex, c.assignedMetricIDs = true, true
	}
}

func (c *partConfig) manifestVersion(cols []ColumnDesc) uint32 {
	switch {
	case !c.primarySeriesIndex:
		return writerVersion(cols)
	case c.assignedMetricIDs:
		return manifestVersionAssignedMetricIDs
	case c.metricReferences && c.multiMetricDictionaries:
		return manifestVersionMultipleMetricDictionaries
	case c.metricReferences:
		return manifestVersionMetricReferences
	case c.scaledCoverage:
		return manifestVersionScaledCoverage
	case c.pagedCoverage:
		return manifestVersionPagedCoverage
	default:
		return manifestVersionPrimarySeriesIndex
	}
}

// WithIndependentGroups makes streaming numeric groups independently readable.
// Call [StreamWriter.EndGroup] between groups.
func WithIndependentGroups() PartOption {
	return func(c *partConfig) { c.independentGroups = true; c.sizing = true }
}

// WithSharedRowGroups marks variable numeric chunks as covering multiple logical row groups.
func WithSharedRowGroups() PartOption {
	return func(c *partConfig) { c.sharedRows = true }
}

// WithRawFloatGroupSelection uses raw encoded sizes for independent float groups
// up to rows. Each candidate still has to preserve the input float bits.
func WithRawFloatGroupSelection(rows int) PartOption {
	return func(c *partConfig) { c.rawFloatGroupRows = rows }
}

// WithGranuleSize sets the sparse-index granularity in rows (default 8192).
func WithGranuleSize(n int) PartOption { return func(c *partConfig) { c.granuleSize = n } }

// WithCompressBlockBytes sets the minimum uncompressed bytes packed into one compression frame of a
// block-framed column (default [defaultCompressBlockBytes]). It decouples the compression unit from
// the decode granule ([WithGranuleSize]): a granule stays the smallest decodable slice, while a frame
// gathers enough consecutive granules to give the compressor real context. Decode-compatible either
// way — the directory records the packing.
func WithCompressBlockBytes(n int) PartOption {
	return func(c *partConfig) { c.compressBytes = n }
}

// WithSortKey names the int64 column that the marks index and time range are built over.
// If unset, the first int64 column is used.
func WithSortKey(name string) PartOption { return func(c *partConfig) { c.sortKey = name } }

// WithCompression sets the default block-compression algorithm for columns that do not
// set [Column.Compress] (default none — the chunk codecs already compress well).
func WithCompression(alg compress.Algorithm) PartOption {
	return func(c *partConfig) { c.defaultComp = alg }
}

// WithCompressionLevel sets the compression level used by the block compressors (default
// [compress.LevelDefault]). It is decode-irrelevant — the reader reconstructs the decompressor
// from the per-column algorithm recorded in the manifest, regardless of the level data was written
// at — so a merge can rewrite cold parts at a higher ratio with no format change.
func WithCompressionLevel(level compress.Level) PartOption {
	return func(c *partConfig) { c.level = level }
}

// WithCompressors makes the writer compress through cs, where one matches a column's algorithm and
// the writer's level, instead of a compressor of its own — so writers open at once share one set of
// pooled encoders. A zstd encoder at the best level holds tens of MiB while its pool keeps it.
func WithCompressors(cs ...*compress.Compressor) PartOption {
	return func(c *partConfig) { c.given = append(c.given, cs...) }
}

// WithFrameCompressors makes a [StreamWriter] compress its columns' frames through cs, where one
// matches a column's algorithm and the writer's level; whole objects — a dictionary region, a
// column written unframed — still go through [WithCompressors] or the writer's own. A frame is
// bounded where those are not, so its encoder can be sized for it ([NewFrameCompressor]).
func WithFrameCompressors(cs ...*compress.Compressor) PartOption {
	return func(c *partConfig) { c.givenFrames = append(c.givenFrames, cs...) }
}

// NewFrameCompressor returns a compressor sized for the frames a writer seals at the default
// compression block size. A frame seals at the first granule that takes it past the block size, so
// it is the block plus at most one granule's stream; frameCompressorInput covers that for granule
// streams of up to 960 KiB, and a frame that fits compresses to the same bytes a default
// compressor's would.
func NewFrameCompressor(alg compress.Algorithm, level compress.Level) *compress.Compressor {
	return compress.NewFrameCompressor(alg, level, frameCompressorInput)
}

// frameCompressorInput is the frame a [NewFrameCompressor] is sized for. A zstd encoder's tables do
// not shrink with the window, so a window this size costs little over a 128 KiB one, and saves
// the history of the default 8 MiB window.
const frameCompressorInput = 1 << 20

// DefaultSharedDictBytes is the cap [WithSharedDictBytes] defaults to. The cap charges each entry
// its bytes and more, so a dictionary's raw bytes never exceed it.
const DefaultSharedDictBytes = defaultSharedDictBytes

// WithSharedDictBytes caps the resident size of a bytes column's shared dictionary: its entries'
// bytes plus a fixed per-entry overhead (default 32 MiB). A granule whose new values would pass the
// cap self-encodes instead of joining. n is clamped to [0, 64 MiB], the format's ceiling.
func WithSharedDictBytes(n int64) PartOption {
	return func(c *partConfig) { c.dictCap = min(max(n, 0), maxSharedDictRaw) }
}

// WithSizingStats records [ColumnSizing] for every column with an object, so a merge can bound its
// memory from the manifest alone. A part carrying it needs a manifest version-3 reader.
func WithSizingStats() PartOption { return func(c *partConfig) { c.sizing = true } }

// WithRollup records r as the downsampling layout the part's rows were written under
// ([Manifest.Rollup]). Without it the manifest carries none and reads as unknown.
func WithRollup(r Rollup) PartOption {
	return func(c *partConfig) {
		c.rollup = &Rollup{Tiers: slices.Clone(r.Tiers)}
	}
}

func (c *partConfig) layout() columnLayout {
	return columnLayout{blockRows: c.granuleSize, compressBytes: c.compressBytes, dictCap: c.dictCap, sizing: c.sizing}
}

// NewPartWriter returns a [PartWriter] with the given options applied.
func NewPartWriter(opts ...PartOption) *PartWriter {
	return &PartWriter{
		partConfig: newPartConfig(opts),
	}
}

// AddColumn appends a column. All columns in a part must have the same row count.
func (w *PartWriter) AddColumn(c Column) error {
	if !c.Kind.valid() {
		return errors.Errorf("block: column %q has invalid kind %d", c.Name, c.Kind)
	}

	codec := c.Codec
	if codec == chunk.CodecNone {
		codec = defaultCodec(c.Kind)
	}

	if err := c.checkObserver(codec); err != nil {
		return err
	}

	n := c.rows()
	if w.haveRows && n != w.rows {
		return errors.Errorf("block: column %q has %d rows, want %d", c.Name, n, w.rows)
	}

	w.rows, w.haveRows = n, true
	w.columns = append(w.columns, c)

	return nil
}

// compressorFor returns the compressor for alg at the writer's level: a matching one the caller
// handed in ([WithCompressors]), else one of the writer's own.
func (c *partConfig) compressorFor(alg compress.Algorithm) *compress.Compressor {
	if comp, ok := c.comps[alg]; ok {
		return comp
	}

	var comp *compress.Compressor

	for _, g := range c.given {
		if g.Algorithm() == alg && g.Level() == c.level {
			comp = g
		}
	}

	if comp == nil {
		comp = compress.NewCompressor(alg, c.level)
	}

	if c.comps == nil {
		c.comps = make(map[compress.Algorithm]*compress.Compressor)
	}

	c.comps[alg] = comp

	return comp
}

// frameCompressorFor returns the compressor frames of alg go through: a matching one handed in
// ([WithFrameCompressors]), else [partConfig.compressorFor]'s.
func (c *partConfig) frameCompressorFor(alg compress.Algorithm) *compress.Compressor {
	for _, g := range c.givenFrames {
		if g.Algorithm() == alg && g.Level() == c.level {
			return g
		}
	}

	return c.compressorFor(alg)
}

// builtPart is the in-memory serialized form of a part: one object per column (nil for
// constant columns), the marks object, and the manifest object.
type builtPart struct {
	objects  [][]byte
	marks    []byte
	manifest []byte
}

func (w *PartWriter) build() (builtPart, error) {
	if w.independentGroups {
		return builtPart{}, errors.New("block: independent groups require StreamWriter")
	}
	if len(w.columns) == 0 {
		return builtPart{}, errors.New("block: part has no columns")
	}

	descs := make([]ColumnDesc, len(w.columns))
	objects := make([][]byte, len(w.columns))

	for i := range w.columns {
		c := &w.columns[i]

		alg := c.Compress
		if alg == compress.AlgorithmNone {
			alg = w.defaultComp
		}

		desc, obj, err := buildColumnWith(*c, w.compressorFor(alg), w.layout())
		if err != nil {
			return builtPart{}, errors.Wrapf(err, "column %q", c.Name)
		}

		desc.Bytes = int64(len(obj))
		descs[i] = desc
		objects[i] = obj
	}

	m := Manifest{
		Version:     w.manifestVersion(descs),
		RowCount:    w.rows,
		GranuleSize: w.granuleSize,
		Columns:     descs,
		Rollup:      w.rollup,
	}

	marks := Marks{GranuleSize: w.granuleSize}
	if idx := w.sortKeyIndex(); idx >= 0 {
		marks = BuildMarks(w.columns[idx].Int64, w.granuleSize)
		m.MinTime, m.MaxTime = descs[idx].MinInt64, descs[idx].MaxInt64
	}

	encodedMarks := marks.Encode(nil)
	m.DiskBytes = objectBytes(objects, encodedMarks)
	m.RawBytes = rawBytes(w.columns)

	return builtPart{objects: objects, marks: encodedMarks, manifest: m.Encode(nil)}, nil
}

// sortKeyIndex returns the index of the sort-key column: the one named by [WithSortKey],
// or the first int64 column if unnamed, or -1 if there is no int64 column.
func (w *PartWriter) sortKeyIndex() int {
	for i := range w.columns {
		c := &w.columns[i]
		if w.sortKey != "" {
			if c.Name == w.sortKey && c.Kind == KindInt64 {
				return i
			}

			continue
		}

		if c.Kind == KindInt64 {
			return i
		}
	}

	return -1
}

// WritePart serializes the writer's columns and writes the part's objects under prefix
// on b. Column and marks objects are written first; the manifest is written LAST so the
// part only becomes readable once fully committed. The objects are written deferred: the caller
// runs [backend.SyncPrefix] on prefix before anything durable names the part.
func WritePart(ctx context.Context, b backend.Backend, prefix string, w *PartWriter) error {
	built, err := w.build()
	if err != nil {
		return err
	}

	return built.write(ctx, b, prefix)
}

// WritePartWithReader writes the part and returns a reader built from its finalized manifest.
// The caller must sync the part before publishing it.
func WritePartWithReader(ctx context.Context, b backend.Backend, prefix string, w *PartWriter, opts ...ReadOption) (*PartReader, error) {
	built, err := w.build()
	if err != nil {
		return nil, err
	}
	m, err := DecodeManifest(built.manifest)
	if err != nil {
		return nil, err
	}
	if err := built.write(ctx, b, prefix); err != nil {
		return nil, err
	}
	return newPartReader(b, prefix, m, sha256.Sum256(built.manifest), opts), nil
}

// objectBytes totals the part's column and marks objects; a constant-collapsed column has none.
func objectBytes(objects [][]byte, marks []byte) int64 {
	total := int64(len(marks))
	for _, obj := range objects {
		total += int64(len(obj))
	}

	return total
}

// write stores the part's objects under prefix on b, manifest LAST so the part only becomes
// readable once fully committed.
func (p builtPart) write(ctx context.Context, b backend.Backend, prefix string) error {
	for i, obj := range p.objects {
		if obj == nil {
			continue // constant column: value lives in the manifest
		}

		if err := backend.WriteDeferred(ctx, b, columnKey(prefix, i), obj); err != nil {
			return errors.Wrapf(err, "write column %d", i)
		}
	}

	if err := backend.WriteDeferred(ctx, b, marksKey(prefix), p.marks); err != nil {
		return errors.Wrap(err, "write marks")
	}

	if err := backend.WriteDeferred(ctx, b, manifestKey(prefix), p.manifest); err != nil {
		return errors.Wrap(err, "write manifest")
	}

	return nil
}

// DeletePart removes every object under the part at prefix. The manifest goes first and durably,
// which retires the part in one directory sync: the rest are deleted deferred, and a power cut
// that brings any of them back leaves an orphan with no manifest, which no reader takes for a part
// and the open-time sweep removes.
func DeletePart(ctx context.Context, b backend.Backend, prefix string) error {
	keys, err := b.List(ctx, prefix+"/")
	if err != nil {
		return err
	}

	manifest := manifestKey(prefix)
	if slices.Contains(keys, manifest) {
		if err := b.Delete(ctx, manifest); err != nil {
			return err
		}
	}

	for _, k := range keys {
		if k == manifest {
			continue
		}

		if err := backend.DeleteDeferred(ctx, b, k); err != nil {
			return err
		}
	}

	return nil
}

// PartReader reads a part written by [WritePart]. It loads only the manifest up front;
// columns and marks are read lazily, so a query touches only the objects it references
// (DESIGN.md §7).
type PartReader struct {
	readers        *readerpool.Scope
	b              backend.Backend
	prefix         string
	manifest       Manifest
	manifestDigest [32]byte
	byName         map[string]int
	storedSize     atomic.Pointer[storedPartSize]
	scanCache      *ScanCache
	scanReaderID   uint64
	// compsMu guards comps: Column is called concurrently (overlapping fetches prefetching the
	// same part), and the per-algorithm compressor is created lazily on first use.
	compsMu sync.Mutex
	comps   map[compress.Algorithm]*compress.Compressor
	level   compress.Level
}

// ResidentBytes bounds what the open reader holds: its decoded manifest — a descriptor, name, constant
// value and name-index slot per column — plus retained reader bookkeeping. Decoded columns remain
// the caller's responsibility.
func (r *PartReader) ResidentBytes() int64 {
	const mapSlot = 64

	n := int64(unsafe.Sizeof(*r)) + int64(len(r.prefix)) + int64(len(r.manifest.Columns))*int64(unsafe.Sizeof(ColumnDesc{}))

	for i := range r.manifest.Columns {
		c := &r.manifest.Columns[i]
		n += 2*int64(len(c.Name)) + int64(len(c.ConstBytes)) + mapSlot
	}

	if r.readers != nil {
		n += r.readers.ResidentBytes()
	}
	return n
}

// PartPresent reports whether the part at prefix still exists, by probing its manifest — the object
// [OpenPart] reads first and the commit point of a part write, so its absence is the part's absence.
// It is the liveness check for an already-open part, which needs no reopening but must still be
// noticed when its objects go away.
func PartPresent(ctx context.Context, b backend.Backend, prefix string) (bool, error) {
	if _, err := backend.SizeOf(ctx, b, manifestKey(prefix)); err != nil {
		if errors.Is(err, backend.ErrNotExist) {
			return false, nil
		}

		return false, errors.Wrap(err, "probe manifest")
	}

	return true, nil
}

// OpenPart reads a part's manifest from b under prefix and returns a reader. It returns
// an error (wrapping [ErrCorrupt] or [backend.ErrNotExist]) if the manifest is absent or
// malformed — an incompletely written part (no manifest) is therefore not readable.
func OpenPart(ctx context.Context, b backend.Backend, prefix string, opts ...ReadOption) (*PartReader, error) {
	// Column/marks/manifest objects are decoded, never mutated, so the no-copy read view is safe.
	raw, err := backend.ReadView(ctx, b, manifestKey(prefix))
	if err != nil {
		return nil, errors.Wrap(err, "read manifest")
	}

	m, err := DecodeManifest(raw)
	if err != nil {
		return nil, err
	}
	return newPartReader(b, prefix, m, sha256.Sum256(raw), opts), nil
}

func newPartReader(b backend.Backend, prefix string, m Manifest, digest [32]byte, opts []ReadOption) *PartReader {
	byName := make(map[string]int, len(m.Columns))
	for i := range m.Columns {
		byName[m.Columns[i].Name] = i
	}

	r := &PartReader{
		b:              b,
		prefix:         prefix,
		manifest:       m,
		manifestDigest: digest,
		byName:         byName,
		comps:          make(map[compress.Algorithm]*compress.Compressor),
		level:          compress.LevelDefault,
	}

	if readerpool.Supported(b) {
		if _, known := backend.ReaderMemory(b, manifestKey(prefix)); known {
			r.readers = readerpool.NewScope()
		}
	}
	for _, opt := range opts {
		opt(r)
	}

	return r
}

// ReadOption configures a [PartReader].
type ReadOption func(*PartReader)

// WithReadCompressors makes the reader decompress through cs, one per algorithm, instead of
// compressors of its own, so every reader of one owner shares its pooled decoders: a zstd decoder
// costs its buffers and tables anew in each pool it is built in, and a store holds thousands of parts.
func WithReadCompressors(cs ...*compress.Compressor) ReadOption {
	return func(r *PartReader) {
		for _, c := range cs {
			r.comps[c.Algorithm()] = c
		}
	}
}

// NewReadCompressors returns a [WithReadCompressors] over a fresh compressor for every algorithm a
// part may be written in, for an owner to hand every reader it opens.
func NewReadCompressors() ReadOption {
	return WithReadCompressors(
		compress.NewCompressor(compress.AlgorithmZSTD, compress.LevelDefault),
		compress.NewCompressor(compress.AlgorithmLZ4, compress.LevelDefault),
	)
}

// Manifest returns the part's decoded manifest.
func (r *PartReader) Manifest() Manifest { return r.manifest }

// ManifestDigest returns the digest of the exact persisted manifest bytes.
func (r *PartReader) ManifestDigest() [32]byte { return r.manifestDigest }

// CoverageObjectsPresent verifies the sizes and lossless encoding of the local part objects.
func (r *PartReader) CoverageObjectsPresent(ctx context.Context) bool {
	var columns int64
	for i := range r.manifest.Columns {
		desc := &r.manifest.Columns[i]
		if desc.FloatPrecisionBits != 0 {
			return false
		}
		if desc.Const {
			continue
		}
		if !desc.Checked || desc.Bytes <= 0 || desc.Bytes > r.manifest.DiskBytes-columns {
			return false
		}
		size, known, err := backend.NativeSizeOf(ctx, r.b, columnKey(r.prefix, i))
		if err != nil || !known || size != desc.Bytes {
			return false
		}
		columns += size
	}
	marks, known, err := backend.NativeSizeOf(ctx, r.b, marksKey(r.prefix))
	return err == nil && known && marks > 0 && marks == r.manifest.DiskBytes-columns
}

// ManifestDigest reads a part manifest's content digest without opening its columns.
func ManifestDigest(ctx context.Context, b backend.Backend, prefix string) ([32]byte, error) {
	raw, err := backend.ReadView(ctx, b, manifestKey(prefix))
	if err != nil {
		return [32]byte{}, errors.Wrap(err, "read manifest digest")
	}
	return sha256.Sum256(raw), nil
}

// RowCount returns the number of rows in the part.
func (r *PartReader) RowCount() int { return r.manifest.RowCount }

// ColumnNames returns the column names in part order.
func (r *PartReader) ColumnNames() []string {
	names := make([]string, len(r.manifest.Columns))
	for i := range r.manifest.Columns {
		names[i] = r.manifest.Columns[i].Name
	}

	return names
}

// Column returns a lazy reader for the named column. A constant column is synthesized
// from the manifest with no I/O; otherwise its object is read from the backend.
func (r *PartReader) Column(ctx context.Context, name string) (*ColumnReader, error) {
	ctx = r.ReaderContext(ctx)
	i, ok := r.byName[name]
	if !ok {
		return nil, errors.Errorf("block: no column %q", name)
	}

	desc := r.manifest.Columns[i]
	comp := r.compressorFor(desc.Compress)

	if desc.Const {
		return r.columnReader(desc, nil, comp), nil
	}

	timing := obs.FetchTraceFrom(ctx)
	started := timing.Start()
	obj, err := backend.ReadView(ctx, r.b, columnKey(r.prefix, i))
	timing.End(obs.FetchWholeColumnRead, started)
	if err != nil {
		return nil, errors.Wrapf(err, "read column %q", name)
	}

	// Both writers record the exact size, so a mismatch is an object altered or cut short.
	if desc.Bytes > 0 && int64(len(obj)) != desc.Bytes {
		return nil, errors.Wrapf(ErrCorrupt, "column %q: object of %d bytes, the manifest says %d", name, len(obj), desc.Bytes)
	}

	return r.columnReader(desc, obj, comp), nil
}

// ColumnDescByName returns the named column's descriptor from the already-loaded manifest, without
// reading the column object — so a caller can check Const/Blocked/Codec before deciding whether to
// read and decode the column. ok is false for an unknown column.
func (r *PartReader) ColumnDescByName(name string) (ColumnDesc, bool) {
	i, ok := r.byName[name]
	if !ok {
		return ColumnDesc{}, false
	}

	return r.manifest.Columns[i], true
}

// Marks reads the legacy sparse index; variable numeric chunks return an empty index.
// Use [Decoder.BlockTimeBounds] for their inline bounds.
func (r *PartReader) Marks(ctx context.Context) (Marks, error) {
	ctx = r.ReaderContext(ctx)
	for i := range r.manifest.Columns {
		column := &r.manifest.Columns[i]
		if column.Kind != KindBytes && column.MaxBlockRows > 0 {
			return Marks{GranuleSize: r.manifest.GranuleSize}, nil
		}
	}
	raw, err := backend.ReadView(ctx, r.b, marksKey(r.prefix))
	if err != nil {
		return Marks{}, errors.Wrap(err, "read marks")
	}
	return DecodeMarks(raw)
}

// ReaderContext binds immutable object reads to this part's operation generation.
func (r *PartReader) ReaderContext(ctx context.Context) context.Context {
	if r == nil || r.readers == nil {
		return ctx
	}
	return r.readers.Context(ctx)
}

// AcquireReaders protects idle handles from ordinary LRU eviction during an operation.
func (r *PartReader) AcquireReaders() {
	if r != nil && r.readers != nil {
		r.readers.Acquire()
	}
}

// ReleaseReaders ends one [AcquireReaders] pin.
func (r *PartReader) ReleaseReaders() {
	if r != nil && r.readers != nil {
		r.readers.Release()
	}
}

// Close retires this part's retained file handles; active reads may finish first.
func (r *PartReader) Close() error {
	if r == nil || r.readers == nil {
		return nil
	}
	return r.readers.Close()
}

func (r *PartReader) columnReader(desc ColumnDesc, obj []byte, comp *compress.Compressor) *ColumnReader {
	cr := newColumnReader(desc, obj, comp, r.manifest.RowCount)
	cr.limits = columnLimits(desc, r.manifest.RawBytes, r.manifest.RowCount)

	return cr
}

func (r *PartReader) compressorFor(alg compress.Algorithm) *compress.Compressor {
	r.compsMu.Lock()
	defer r.compsMu.Unlock()

	c, ok := r.comps[alg]
	if !ok {
		c = compress.NewCompressor(alg, r.level)
		r.comps[alg] = c
	}

	return c
}
