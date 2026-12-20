package block

import (
	"encoding/binary"
	"hash/crc32"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/bitstream"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

// Kind is the physical type of a column's values (DESIGN.md §6). It selects which
// typed slice a [Column] carries and which codec family applies. Values are
// persisted in the manifest; never reorder.
type Kind uint8

const (
	// KindInt64 is an int64 column (timestamps, counters, series ids).
	KindInt64 Kind = iota
	// KindFloat64 is a float64 column (gauge/sum values).
	KindFloat64
	// KindBytes is a []byte column (low-cardinality attributes, strings).
	KindBytes
	// KindInt128 is a 128-bit id column ([chunk.U128]), e.g. the SeriesID sort key of a
	// metric part. RLE-coded; carries no min/max or constant value in the manifest.
	KindInt128
)

// String returns a stable lower-case kind name.
func (k Kind) String() string {
	switch k {
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	case KindBytes:
		return "bytes"
	case KindInt128:
		return "int128"
	default:
		return "unknown"
	}
}

func (k Kind) valid() bool { return k <= KindInt128 }

// manifest framing constants. The manifest is the last object written for a part
// (the commit point) and is the entry point a reader parses first.
const (
	manifestMagic uint32 = 0x4F54504D // "OTPM" (OTel Part Manifest)
	// manifestVersion is the newest version this reader accepts.
	manifestVersion uint32 = manifestVersionAssignedMetricIDs
	// manifestVersionMin is the oldest version this reader accepts.
	manifestVersionMin uint32 = 1
	// manifestVersionChecked is the first version whose column objects carry checksums.
	manifestVersionChecked uint32 = 2
	// manifestVersionExt is the first version whose column descriptors carry an xflags byte. A
	// writer emits it only for a part that sets some xflags bit and version 2 otherwise.
	manifestVersionExt uint32 = 3
	// Version 4 uses an authoritative series index outside the column set.
	manifestVersionPrimarySeriesIndex uint32 = 4
	// Version 5 binds paged coverage to the primary series index.
	manifestVersionPagedCoverage uint32 = 5
	// manifestVersionByteChunks supports byte columns with independently sized chunks.
	manifestVersionByteChunks uint32 = 6
	// Version 7 allows millisecond-scaled coverage pages.
	manifestVersionScaledCoverage             uint32 = 7
	manifestVersionMetricReferences           uint32 = 8
	manifestVersionMultipleMetricDictionaries uint32 = 9
	manifestVersionAssignedMetricIDs          uint32 = 10

	// maxPartRows is the defensive ceiling on a decoded row count; a count above it is a corrupt
	// manifest. It is not 1<<31: merges write metric parts past that (3.3 B rows seen), which then
	// failed to open. What it has to stop is the int conversion wrapping negative.
	maxPartRows uint64 = 1 << 40

	// flagConst marks a constant-collapsed column (single value, no data object).
	flagConst byte = 1 << 0
	// flagLossy marks a float column carrying a non-zero lossy precision budget; when set, one
	// byte (FloatPrecisionBits) follows the flags byte. Absent on lossless columns, so existing
	// parts and the common path keep their exact layout.
	flagLossy byte = 1 << 1
	// flagBlocked marks a block-framed column (its object is a [blockDir] + per-block codec streams
	// rather than a single stream). Additive like flagLossy: an unblocked column leaves it clear and
	// keeps the prior byte-for-byte layout, so existing parts read unchanged.
	flagBlocked byte = 1 << 2
	// flagFramed marks a blocked column whose object uses the frame-packed directory (several decode
	// granules per compression frame). Clear on the older one-compressed-block-per-granule layout,
	// which the reader still parses. Meaningful only together with flagBlocked.
	flagFramed byte = 1 << 3
	// flagLevel marks a column carrying a non-zero compression level; when set, one byte (Level)
	// follows the flags byte (after the flagLossy byte, when both are present). The level is
	// decode-irrelevant — the reader reconstructs the decompressor from the algorithm alone — and is
	// recorded purely so the merge engine can tell a part already at the target level from one below
	// it, the fixed point of the graduated compression ladder.
	flagLevel byte = 1 << 4
	// flagFooter marks a framed column whose directory sits at the END of the object, after the
	// frames, with a fixed 4-byte little-endian directory length closing it. It is what lets a writer
	// hand each compression frame to the backend as it seals instead of holding the whole column:
	// with the directory leading, no byte of the object is final until the last frame is. Decode is
	// otherwise identical — same directory fields, same frames. Meaningful only with flagFramed.
	flagFooter byte = 1 << 5
	// flagBytes marks a column carrying its object's byte size; when set, a uvarint follows the
	// flags byte (after the flagLossy and flagLevel bytes, when present). It lets a ranged reader
	// locate the object's trailer without asking the backend how big the object is — a question
	// whose fallback answer is "read the whole object", which is the cost the ranged read exists to
	// avoid. Absent on parts written before it existed, which fall back to that question.
	flagBytes byte = 1 << 6
	// flagSharedDict marks a block-framed bytes column whose dictionary is written once for the
	// column, ahead of the frames, with each granule holding ids into it (or opting out and
	// self-encoding). Per-granule dictionaries lose every repeat crossing a granule boundary, which
	// on a column of repeating blobs is most of them. Meaningful only with flagBlocked.
	flagSharedDict byte = 1 << 7
)

// xflags bits, the per-column extension byte of a version-3 descriptor. Unlike the flags byte, an
// unknown bit is [ErrUnsupportedVersion]: each bit gates fields a reader must parse.
const (
	// xTrailerDict marks a shared-dictionary column whose dictionary sits after its frames.
	xTrailerDict byte = 1 << 0
	// xSizing marks a column carrying [ColumnDesc.Sizing].
	xSizing     byte = 1 << 1
	xVariable   byte = 1 << 2
	xTimeBounds byte = 1 << 3

	xCompactDir       byte = 1 << 4
	xSharedRows       byte = 1 << 5
	xPackedSeriesRows byte = 1 << 6
	xPagedDir         byte = 1 << 7

	xKnown = xTrailerDict | xSizing | xVariable | xTimeBounds | xCompactDir | xSharedRows | xPackedSeriesRows | xPagedDir
)

// maxSharedDictRaw is the format ceiling on a shared dictionary's decompressed size. Writers clamp
// their byte cap to it ([WithSharedDictBytes]), so no written dictionary exceeds what a reader
// accepts.
const maxSharedDictRaw = 64 << 20

// ErrCorrupt is returned when a manifest (or any part metadata) fails to parse:
// bad magic, CRC mismatch, truncation, or an out-of-range field.
var ErrCorrupt = errors.New("block: corrupt metadata")

// ErrUnsupportedVersion is returned (wrapped) for a manifest newer than this reader: an intact part
// written by a later release. It wraps [ErrCorrupt], so callers that only fail on corruption still do.
var ErrUnsupportedVersion = errors.Wrap(ErrCorrupt, "newer than this reader")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ColumnDesc describes one column in a part: its identity, codecs, constant value (if
// collapsed), and numeric min/max stats. Data offsets are absent — each column is its
// own backend object keyed by ordinal (DESIGN.md §14 M1 multi-key layout).
type ColumnDesc struct {
	Name     string
	Kind     Kind
	Codec    chunk.Codec
	Compress compress.Algorithm
	Const    bool

	// Constant value, set iff Const, by Kind.
	ConstInt64   int64
	ConstFloat64 float64
	ConstBytes   []byte

	// Numeric min/max (KindInt64/KindFloat64). Unused for KindBytes.
	MinInt64, MaxInt64     int64
	MinFloat64, MaxFloat64 float64

	// FloatPrecisionBits is the lossy precision budget a float column was encoded under (the
	// significant mantissa bits retained): 0 ⇒ lossless. Persisted only when non-zero (a
	// flag-gated byte), so lossless parts keep their byte-for-byte layout. The merge engine reads
	// it as the fixed point for age-tiered precision — it never re-coarsens a part already at or
	// below the target budget.
	FloatPrecisionBits uint8

	// Blocked marks a block-framed column: its object is a [blockDir] + per-block codec streams
	// (see blockcolumn.go) instead of a single stream, so a reader can decode one block at a time.
	// Persisted via [flagBlocked]; clear on the prior single-stream layout.
	Blocked bool
	// MaxBlockRows caps variable numeric chunks; zero selects fixed granules.
	MaxBlockRows int
	// SharedRows allows several logical row groups to share one variable numeric chunk.
	SharedRows bool
	// TimeBounds records per-chunk int64 bounds in the variable directory.
	TimeBounds bool

	// Framed marks a blocked column written with the frame-packed directory, where a compression
	// frame spans several decode granules so the compressor sees more than one granule of context.
	// Persisted via [flagFramed]; clear on the older one-block-per-granule layout, which is still
	// read. Set by the writer on every blocked column it produces.
	Framed bool

	// SharedDict marks a block-framed bytes column carrying one dictionary for the whole column
	// ahead of its frames, each granule holding ids into it or self-encoding. Persisted via
	// [flagSharedDict].
	SharedDict bool

	// Footer marks a framed column whose directory trails the frames instead of leading them, the
	// layout a streaming writer emits (see [flagFooter]). Persisted via [flagFooter]; clear on a
	// column written whole, which keeps the directory-first layout byte for byte.
	Footer bool

	// Bytes is the size of the column's backend object, 0 when unknown (a constant column has no
	// object, and a part written before [flagBytes] existed did not record one). Persisted only when
	// non-zero. It exists so opening a column for ranged reads costs no round trip of its own.
	Bytes int64

	// Checked reports that the column's object carries CRC32C checksums over its data — per
	// compression frame for a framed column, a trailing one over the whole object otherwise — which
	// the read path verifies. It is not a persisted field of its own: it follows from the enclosing
	// manifest's version, and the writer sets it on every column it produces.
	Checked bool

	// Level is the compression level the column's data was written at (0 ⇒ the algorithm default, or
	// no compression). Persisted only when non-zero, via [flagLevel]. Decode ignores it; the merge
	// engine reads it as the fixed point of the compression ladder.
	Level compress.Level

	// TrailerDict marks a [ColumnDesc.SharedDict] column laid out as frames, then its dictionary,
	// then its footer directory. DictOff and DictLen locate the dictionary region, DictRaw is its
	// decompressed size and DictEntries its entry count; all four are zero otherwise.
	TrailerDict                            bool
	DictOff, DictLen, DictRaw, DictEntries int64

	// PackedSeriesRows marks the first column of a metric part whose SIDX packs row starts.
	PackedSeriesRows bool

	// CompactDir stores a bounded compressed directory for independent numeric chunks.
	CompactDir bool
	// PagedDir stores independently compressed directory pages in the numeric column footer.
	PagedDir bool

	// HasSizing reports that Sizing is set, which a writer given [WithSizingStats] does for every
	// column with an object.
	HasSizing bool
	Sizing    ColumnSizing
}

// ColumnSizing is what bounds a column's decode, recorded so a merge can be sized from the manifest
// alone. An unframed column sets only StreamRaw. Readers verify it against the directory, so a
// manifest cannot understate the column it describes.
type ColumnSizing struct {
	// DirLen is the directory's encoded length, its checksum included and a footer's length word
	// excluded.
	DirLen      int64
	NumGranules int64
	NumFrames   int64
	// MaxFrameBytes is the largest compressed frame; MaxFrameRaw the largest decompressed one.
	MaxFrameBytes int64
	MaxFrameRaw   int64
	MaxGranuleRaw int64
	// StreamRaw is the granule streams' total, or an unframed column's decompressed stream.
	StreamRaw int64
}

func (s *ColumnSizing) fields() [7]*int64 {
	return [7]*int64{
		&s.DirLen, &s.NumGranules, &s.NumFrames,
		&s.MaxFrameBytes, &s.MaxFrameRaw, &s.MaxGranuleRaw, &s.StreamRaw,
	}
}

// Manifest is the part descriptor: format version, row count, time range, granule size,
// and the per-column descriptors. It is serialized to the `{prefix}/manifest` object,
// CRC32C-checked, and written last to commit the part.
type Manifest struct {
	Version     uint32
	RowCount    int
	MinTime     int64
	MaxTime     int64
	GranuleSize int
	Columns     []ColumnDesc
	// DiskBytes is the encoded size of the part's column and marks objects, excluding the manifest
	// itself (which cannot size itself) and the engine's sidecars. The merge cap is denominated in
	// it, so the cap means bytes on disk rather than a row estimate.
	//
	// Trailing, so a manifest without it reads as 0 and an older reader ignores it.
	DiskBytes int64
	// RawBytes is the part's *decoded* footprint: the bytes its column values occupy in memory,
	// which is what a merge's working set is made of. DiskBytes cannot stand in for it — the ratio
	// between them is the compression ratio, which varies per column and per dataset — so a merge
	// bounded by memory is denominated in this instead.
	//
	// Trailing, like DiskBytes, and 0 in a manifest written before it existed.
	RawBytes int64
	// Rollup is the downsampling layout the part's rows have had applied. nil is unknown: what a
	// manifest without it, or with a malformed one, decodes to. Trailing, after RawBytes.
	Rollup *Rollup
	// BindingNonce distinguishes immutable part instances with otherwise identical descriptors.
	BindingNonce [16]byte
}

// RequiresSeriesIndex reports whether a primary series index supplies the part's series row ranges.
func (m Manifest) RequiresSeriesIndex() bool {
	return m.Version == manifestVersionPrimarySeriesIndex || m.Version == manifestVersionPagedCoverage ||
		m.Version == manifestVersionScaledCoverage || m.RequiresMetricReferences() || m.RequiresAssignedMetricIDs()
}

// RequiresAssignedMetricIDs reports whether the primary index holds stable 64-bit metric IDs.
func (m Manifest) RequiresAssignedMetricIDs() bool {
	return m.Version == manifestVersionAssignedMetricIDs
}

// RequiresMetricReferences reports whether SIDX entries address an external descriptor dictionary.
func (m Manifest) RequiresMetricReferences() bool {
	return m.Version == manifestVersionMetricReferences || m.RequiresMultipleMetricDictionaries()
}

// RequiresMultipleMetricDictionaries reports whether SIDX carries a dictionary table.
func (m Manifest) RequiresMultipleMetricDictionaries() bool {
	return m.Version == manifestVersionMultipleMetricDictionaries
}

// RequiresPackedSeriesRows reports whether the primary series index uses packed row entries.
func (m Manifest) RequiresPackedSeriesRows() bool {
	return len(m.Columns) > 0 && m.Columns[0].PackedSeriesRows
}

// Rollup is the downsampling layout a part was last written under. No tiers means none was
// applied: the rows are raw.
type Rollup struct {
	Tiers []RollupTier
}

// RollupTier is one tier of a [Rollup]: rows older than Before reduced to one per Interval-wide
// bucket by Agg, an aggregation id this package does not interpret. Interval must be positive.
type RollupTier struct {
	Before   int64
	Interval int64
	Agg      uint8
}

// flags packs the descriptor's flag-gated fields into the manifest flags byte. Each optional field
// is present in the encoding only when its bit is set, which is what keeps a column that does not
// use one byte-identical to how an earlier writer would have laid it out.
func (c *ColumnDesc) flags() byte {
	var flags byte

	for _, f := range []struct {
		set bool
		bit byte
	}{
		{c.Const, flagConst},
		{c.FloatPrecisionBits != 0, flagLossy},
		{c.Blocked, flagBlocked},
		{c.Framed, flagFramed},
		{c.Footer, flagFooter},
		{c.Level != 0, flagLevel},
		{c.Bytes != 0, flagBytes},
		{c.SharedDict, flagSharedDict},
	} {
		if f.set {
			flags |= f.bit
		}
	}

	return flags
}

func (c *ColumnDesc) xflags() byte {
	var x byte
	if c.MaxBlockRows > 0 {
		x |= xVariable
	}
	if c.TimeBounds {
		x |= xTimeBounds
	}
	if c.SharedRows {
		x |= xSharedRows
	}
	if c.CompactDir {
		x |= xCompactDir
	}
	if c.PagedDir {
		x |= xPagedDir
	}
	if c.PackedSeriesRows {
		x |= xPackedSeriesRows
	}
	if c.TrailerDict {
		x |= xTrailerDict
	}

	if c.HasSizing {
		x |= xSizing
	}

	return x
}

// writerVersion is the version a part with these columns is written under: the extension version
// only when some column needs it, so a part that does not stays readable by a version-2 reader.
func writerVersion(cols []ColumnDesc) uint32 {
	for i := range cols {
		if cols[i].Kind == KindBytes && cols[i].MaxBlockRows > 0 {
			return manifestVersionByteChunks
		}
	}
	for i := range cols {
		if cols[i].xflags() != 0 {
			return manifestVersionExt
		}
	}

	return manifestVersionChecked
}

// Encode appends the binary manifest to dst and returns the extended slice. Layout:
//
//	[u32 magic][uvarint version][uvarint rowCount][varint minTime][varint maxTime]
//	[uvarint granuleSize][uvarint colCount]
//	  per column: [uvarint nameLen][name][byte kind][byte codec][byte compress][byte flags]
//	              [byte xflags if version ≥ 3]
//	              [byte precisionBits if flagLossy][byte level if flagLevel]
//	              [uvarint objectBytes if flagBytes]
//	              [uvarint dictOff, dictLen, dictRaw, dictEntries if xTrailerDict]
//	              [uvarint the seven ColumnSizing fields, in declaration order, if xSizing]
//	              [numeric min/max per kind][const value per kind if flagConst]
//	[uvarint diskBytes][uvarint rawBytes]
//	[uvarint n][n × (varint before, uvarint interval, byte agg)] if Rollup != nil
//	[u32 CRC32C over all the above]
func (m Manifest) Encode(dst []byte) []byte {
	start := len(dst)

	w := bitstream.NewWriter(dst)
	putU32(w, manifestMagic)
	w.WriteUvarint(uint64(m.Version))
	w.WriteUvarint(uint64(m.RowCount))
	w.WriteVarint(m.MinTime)
	w.WriteVarint(m.MaxTime)
	w.WriteUvarint(uint64(m.GranuleSize))
	w.WriteUvarint(uint64(len(m.Columns)))

	for i := range m.Columns {
		c := &m.Columns[i]
		w.WriteUvarint(uint64(len(c.Name)))
		w.AppendString(c.Name)
		_ = w.WriteByte(byte(c.Kind))
		_ = w.WriteByte(byte(c.Codec))
		_ = w.WriteByte(byte(c.Compress))

		flags := c.flags()
		_ = w.WriteByte(flags)

		var x byte
		if m.Version >= manifestVersionExt {
			x = c.xflags()
			_ = w.WriteByte(x)
		}

		c.encodeOptions(w, flags, x)

		switch c.Kind {
		case KindInt64:
			w.WriteVarint(c.MinInt64)
			w.WriteVarint(c.MaxInt64)

			if c.Const {
				w.WriteVarint(c.ConstInt64)
			}
		case KindFloat64:
			putU64(w, math.Float64bits(c.MinFloat64))
			putU64(w, math.Float64bits(c.MaxFloat64))

			if c.Const {
				putU64(w, math.Float64bits(c.ConstFloat64))
			}
		case KindBytes:
			if c.Const {
				w.WriteUvarint(uint64(len(c.ConstBytes)))
				w.WriteBytes(c.ConstBytes)
			}
		case KindInt128:
			// No min/max or constant value: id columns are never constant-collapsed.
		}
	}

	m.encodeTrailer(w)
	w.PadToByte()
	out := w.Bytes()
	crc := crc32.Checksum(out[start:], castagnoli)

	return binary.BigEndian.AppendUint32(out, crc)
}

// DecodeManifest parses a manifest object. It verifies the CRC and bounds-checks every
// field, returning an [ErrCorrupt]-wrapping error on any malformed input — it never
// panics, so it is safe to fuzz on arbitrary bytes.
func DecodeManifest(src []byte) (Manifest, error) {
	if len(src) < 4 {
		return Manifest{}, errors.Wrap(ErrCorrupt, "too short for CRC")
	}

	body := src[:len(src)-4]
	want := binary.BigEndian.Uint32(src[len(src)-4:])

	if crc32.Checksum(body, castagnoli) != want {
		return Manifest{}, errors.Wrap(ErrCorrupt, "CRC mismatch")
	}

	r := bitstream.NewReader(body)

	magic, err := getU32(r)
	if err != nil || magic != manifestMagic {
		return Manifest{}, errors.Wrap(ErrCorrupt, "bad magic")
	}

	var m Manifest

	version, err := r.ReadUvarint()
	if err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "version")
	}

	if version > uint64(manifestVersion) {
		return Manifest{}, errors.Wrapf(ErrUnsupportedVersion,
			"unsupported version %d, want %d..%d", version, manifestVersionMin, manifestVersion)
	}

	if version < uint64(manifestVersionMin) {
		return Manifest{}, errors.Wrapf(ErrCorrupt,
			"unsupported version %d, want %d..%d", version, manifestVersionMin, manifestVersion)
	}

	m.Version = uint32(version)

	rowCount, err := r.ReadUvarint()
	if err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "rowCount")
	}

	// Unlike colCount, a part's row count is not bounded by the manifest's own length, so it is
	// bounded defensively instead: past maxPartRows the int conversion is either negative (a part
	// then opens and panics on the first column read) or a row count no writer can produce.
	if rowCount > maxPartRows {
		return Manifest{}, errors.Wrapf(ErrCorrupt, "rowCount %d exceeds %d", rowCount, maxPartRows)
	}

	m.RowCount = int(rowCount)

	if m.MinTime, err = r.ReadVarint(); err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "minTime")
	}

	if m.MaxTime, err = r.ReadVarint(); err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "maxTime")
	}

	granuleSize, err := r.ReadUvarint()
	if err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "granuleSize")
	}

	// A granule never holds more rows than a part can, and the bound keeps the readers'
	// RowCount+GranuleSize-1 granule-count arithmetic from overflowing.
	if granuleSize > maxPartRows {
		return Manifest{}, errors.Wrapf(ErrCorrupt, "granuleSize %d exceeds %d", granuleSize, maxPartRows)
	}

	m.GranuleSize = int(granuleSize)

	colCount, err := r.ReadUvarint()
	if err != nil {
		return Manifest{}, errors.Wrap(ErrCorrupt, "colCount")
	}
	// Guard against a huge count driving an OOM allocation: each column needs several
	// bytes, so it cannot exceed the body length.
	if colCount > uint64(len(body)) {
		return Manifest{}, errors.Wrapf(ErrCorrupt, "colCount %d exceeds body", colCount)
	}

	m.Columns = make([]ColumnDesc, 0, colCount)
	for i := range colCount {
		c, err := decodeColumnDesc(r, m.Version, rowCount)
		if err != nil {
			return Manifest{}, errors.Wrapf(err, "column %d", i)
		}

		m.Columns = append(m.Columns, c)
	}

	if err := decodeManifestTrailer(r, &m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// Optional fields are ordered; absent sizing fields read as zero.
func decodeManifestTrailer(r *bitstream.Reader, m *Manifest) error {
	if diskBytes, err := r.ReadUvarint(); err == nil {
		if m.DiskBytes, err = toInt64(diskBytes, "diskBytes"); err != nil {
			return err
		}
		return decodeManifestRawTrailer(r, m)
	}
	return nil
}

func decodeManifestRawTrailer(r *bitstream.Reader, m *Manifest) error {
	if raw, err := r.ReadUvarint(); err == nil {
		if m.RawBytes, err = toInt64(raw, "rawBytes"); err != nil {
			return err
		}
		if !decodeBindingNonce(r, &m.BindingNonce) {
			m.Rollup = decodeRollup(r)
			decodeBindingNonce(r, &m.BindingNonce)
		}
	}
	return nil
}

// encodeTrailer writes the optional fields that follow the column descriptors.
func (m Manifest) encodeTrailer(w *bitstream.Writer) {
	w.WriteUvarint(uint64(m.DiskBytes))
	w.WriteUvarint(uint64(m.RawBytes))

	if m.Rollup != nil {
		w.WriteUvarint(uint64(len(m.Rollup.Tiers)))
		for _, t := range m.Rollup.Tiers {
			w.WriteVarint(t.Before)
			w.WriteUvarint(uint64(t.Interval))
			_ = w.WriteByte(t.Agg)
		}
	}
	if m.BindingNonce != ([16]byte{}) {
		putU32(w, bindingNonceMagic)
		w.WriteBytes(m.BindingNonce[:])
	}
}

const bindingNonceMagic = 0x4f54424e // OTBN.

func decodeBindingNonce(r *bitstream.Reader, nonce *[16]byte) bool {
	if r.Remaining() < 20 {
		return false
	}
	probe := *r
	var magic [4]byte
	if err := probe.ReadBytes(magic[:]); err != nil || binary.BigEndian.Uint32(magic[:]) != bindingNonceMagic {
		return false
	}
	if err := probe.ReadBytes(nonce[:]); err != nil {
		return false
	}
	*r = probe
	return true
}

// rollupTierMinBytes is the smallest encoding of a [RollupTier]: one byte per field.
const rollupTierMinBytes = 3

// decodeRollup reads the optional rollup marker, returning nil (unknown) rather than an error for a
// marker that is absent, truncated or malformed: reading it as raw would re-roll a downsampled part,
// and as corrupt would strand a readable one.
func decodeRollup(r *bitstream.Reader) *Rollup {
	n, err := r.ReadUvarint()
	if err != nil || n > uint64(r.Remaining()/rollupTierMinBytes) {
		return nil
	}

	if n == 0 {
		return &Rollup{}
	}

	tiers := make([]RollupTier, n)
	for i := range tiers {
		before, err := r.ReadVarint()
		if err != nil {
			return nil
		}

		interval, err := r.ReadUvarint()
		if err != nil || interval == 0 || interval > math.MaxInt64 {
			return nil
		}

		agg, err := r.ReadByte()
		if err != nil {
			return nil
		}

		tiers[i] = RollupTier{Before: before, Interval: int64(interval), Agg: agg}
	}

	return &Rollup{Tiers: tiers}
}

func toInt64(v uint64, field string) (int64, error) {
	if v > math.MaxInt64 {
		return 0, errors.Wrapf(ErrCorrupt, "%s %d exceeds MaxInt64", field, v)
	}

	return int64(v), nil
}

// readBytesView reads a uvarint length and that many bytes, rejecting a length past the unread
// remainder before int conversion: a value ≥ 2⁶³ would go negative and panic [bitstream.Reader].
func readBytesView(r *bitstream.Reader, field string) ([]byte, error) {
	n, err := r.ReadUvarint()
	if err != nil {
		return nil, errors.Wrapf(ErrCorrupt, "%s length", field)
	}

	if n > uint64(r.Remaining()) {
		return nil, errors.Wrapf(ErrCorrupt, "%s length %d exceeds remaining %d", field, n, r.Remaining())
	}

	view, err := r.ReadBytesView(int(n))
	if err != nil {
		return nil, errors.Wrap(ErrCorrupt, field)
	}

	return view, nil
}

func decodeColumnDesc(r *bitstream.Reader, version uint32, rows uint64) (ColumnDesc, error) {
	c := ColumnDesc{Checked: version >= manifestVersionChecked}

	name, err := readBytesView(r, "name")
	if err != nil {
		return c, err
	}

	c.Name = string(name)

	kind, err := r.ReadByte()
	if err != nil {
		return c, errors.Wrap(ErrCorrupt, "kind")
	}

	c.Kind = Kind(kind)
	if !c.Kind.valid() {
		return c, errors.Wrapf(ErrCorrupt, "bad kind %d", kind)
	}

	codec, err := r.ReadByte()
	if err != nil {
		return c, errors.Wrap(ErrCorrupt, "codec")
	}

	c.Codec = chunk.Codec(codec)

	comp, err := r.ReadByte()
	if err != nil {
		return c, errors.Wrap(ErrCorrupt, "compress")
	}

	c.Compress = compress.Algorithm(comp)

	flags, err := r.ReadByte()
	if err != nil {
		return c, errors.Wrap(ErrCorrupt, "flags")
	}

	c.Const = flags&flagConst != 0
	c.Blocked = flags&flagBlocked != 0
	c.Framed = flags&flagFramed != 0
	c.SharedDict = flags&flagSharedDict != 0
	c.Footer = flags&flagFooter != 0

	var x byte
	if version >= manifestVersionExt {
		if x, err = r.ReadByte(); err != nil {
			return c, errors.Wrap(ErrCorrupt, "xflags")
		}

		if x&^xKnown != 0 {
			return c, errors.Wrapf(ErrUnsupportedVersion, "unknown xflags %#x", x&^xKnown)
		}
	}

	c.PackedSeriesRows = x&xPackedSeriesRows != 0
	c.PagedDir = x&xPagedDir != 0

	if flags&flagLossy != 0 {
		bits, err := r.ReadByte()
		if err != nil {
			return c, errors.Wrap(ErrCorrupt, "precisionBits")
		}

		c.FloatPrecisionBits = bits
	}

	if flags&flagLevel != 0 {
		level, err := r.ReadByte()
		if err != nil {
			return c, errors.Wrap(ErrCorrupt, "level")
		}

		c.Level = compress.Level(level)
	}

	if flags&flagBytes != 0 {
		n, err := r.ReadUvarint()
		if err != nil {
			return c, errors.Wrap(ErrCorrupt, "objectBytes")
		}

		if c.Bytes, err = toInt64(n, "objectBytes"); err != nil {
			return c, err
		}
	}

	if err := decodeColumnExt(r, &c, x, version, rows); err != nil {
		return c, err
	}
	if err := c.decodeChunkOptions(r, x, version); err != nil {
		return c, err
	}

	switch c.Kind {
	case KindInt64:
		err = decodeInt64Col(r, &c)
	case KindFloat64:
		err = decodeFloat64Col(r, &c)
	case KindBytes:
		err = decodeBytesCol(r, &c)
	case KindInt128:
		// No per-column metadata: id columns carry no min/max or constant value.
	}

	if err != nil {
		return c, err
	}

	return c, nil
}

func decodeInt64Col(r *bitstream.Reader, c *ColumnDesc) error {
	var err error
	if c.MinInt64, err = r.ReadVarint(); err != nil {
		return errors.Wrap(ErrCorrupt, "minInt64")
	}

	if c.MaxInt64, err = r.ReadVarint(); err != nil {
		return errors.Wrap(ErrCorrupt, "maxInt64")
	}

	if c.Const {
		if c.ConstInt64, err = r.ReadVarint(); err != nil {
			return errors.Wrap(ErrCorrupt, "constInt64")
		}
	}

	return nil
}

func decodeFloat64Col(r *bitstream.Reader, c *ColumnDesc) error {
	minBits, err := getU64(r)
	if err != nil {
		return errors.Wrap(ErrCorrupt, "minFloat64")
	}

	maxBits, err := getU64(r)
	if err != nil {
		return errors.Wrap(ErrCorrupt, "maxFloat64")
	}

	c.MinFloat64 = math.Float64frombits(minBits)
	c.MaxFloat64 = math.Float64frombits(maxBits)

	if c.Const {
		cb, err := getU64(r)
		if err != nil {
			return errors.Wrap(ErrCorrupt, "constFloat64")
		}

		c.ConstFloat64 = math.Float64frombits(cb)
	}

	return nil
}

func decodeBytesCol(r *bitstream.Reader, c *ColumnDesc) error {
	if !c.Const {
		return nil
	}

	view, err := readBytesView(r, "constBytes")
	if err != nil {
		return err
	}

	c.ConstBytes = append([]byte(nil), view...)

	return nil
}

// putU32 / getU32 / putU64 / getU64 read and write big-endian fixed-width integers in
// the byte-aligned bitstream (used for magic and float bit patterns).
func putU32(w *bitstream.Writer, v uint32) {
	binary.BigEndian.PutUint32(w.AppendBytes(4), v)
}

func getU32(r *bitstream.Reader) (uint32, error) {
	b, err := r.ReadBytesView(4)
	if err != nil {
		return 0, err
	}

	return binary.BigEndian.Uint32(b), nil
}

func putU64(w *bitstream.Writer, v uint64) {
	binary.BigEndian.PutUint64(w.AppendBytes(8), v)
}

func getU64(r *bitstream.Reader) (uint64, error) {
	b, err := r.ReadBytesView(8)
	if err != nil {
		return 0, err
	}

	return binary.BigEndian.Uint64(b), nil
}

func (c *ColumnDesc) encodeOptions(w *bitstream.Writer, flags, x byte) {
	if flags&flagLossy != 0 {
		_ = w.WriteByte(c.FloatPrecisionBits)
	}

	if flags&flagLevel != 0 {
		_ = w.WriteByte(byte(c.Level))
	}

	if flags&flagBytes != 0 {
		w.WriteUvarint(uint64(c.Bytes))
	}

	if x&xTrailerDict != 0 {
		for _, v := range [...]int64{c.DictOff, c.DictLen, c.DictRaw, c.DictEntries} {
			w.WriteUvarint(uint64(v))
		}
	}

	if x&xSizing != 0 {
		for _, v := range c.Sizing.fields() {
			w.WriteUvarint(uint64(*v))
		}
	}
	if x&xVariable != 0 {
		w.WriteUvarint(uint64(c.MaxBlockRows))
	}
}
