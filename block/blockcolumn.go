package block

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sync"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/obs"
)

// errCursorEOF is returned by a blocked cursor's Next when every block has been consumed. The
// streaming merge drives each cursor with a known row count and never over-reads, so this only
// surfaces a caller bug.
var errCursorEOF = errors.New("block: blocked cursor exhausted")

// Block-framed columns split a column into fixed-size row blocks (granules), each an independent
// codec stream (the chunk codecs reset their running state — delta-of-delta, Gorilla
// leading/trailing — at row 0 of every Encode call, so a granule over rows [lo,hi) is decodable
// without touching any earlier row). A small directory locates each granule, so a reader can decode
// a single one — the basis for sub-part seek (decode only the granules a query's time window or
// matched series' row range touches) without decoding the whole column.
//
// The decode granule and the compression frame are separate: a granule is ~1.6 KB of stream, far too
// little context for an entropy coder, so consecutive granules are concatenated into a compression
// frame of at least compressBytes and the frame is compressed as a unit (ClickHouse's
// index_granularity vs min_compress_block_size). Granularity of decode stays at blockRows;
// granularity of compression is the frame.
//
// Object layout:
//
//	[uvarint nGranules][uvarint blockRows][uvarint nFrames]
//	  per frame:   [uvarint granulesInFrame][uvarint compressedLen][u32le CRC32C]
//	  per granule: [uvarint streamLen]                 (length within the decompressed frame)
//	[u32le CRC32C over the directory fields above]
//	[frame0][frame1]…
//
// Both checksums are present only in a column whose manifest says so ([ColumnDesc.Checked], i.e.
// manifest version ≥ 2). The per-frame CRC32C is over the frame's compressed bytes as stored, and
// the compression frame is the checksum unit because it is already the read unit: a ranged read
// fetches whole frames, so verifying one costs nothing beyond hashing bytes the reader holds
// anyway, and a single checksum over the object would force reading the whole object to verify it —
// destroying the sub-part seek the framing exists for.
//
// The directory gets its own checksum rather than relying on the frames': its granule lengths and
// blockRows are never compared against the frame bytes, so a flipped bit there would place decoded
// rows at the wrong offsets with every frame checksum still passing. It is read up front in one
// piece either way, so checking it costs one hash of a few kilobytes per column.
//
// blockRows is the nominal rows per granule (the last granule may hold fewer); row r lives in
// granule r/blockRows. Each frame is comp.Compress(concatenated streams of its granules). The
// granule boundaries align with the part's marks granules (same size), so the marks index already
// carries each granule's [minTime,maxTime] for time-pruning — the directory need not repeat it.
//
// The prior layout — one compressed block per granule, directory
// [uvarint nBlocks][uvarint blockRows][nBlocks × uvarint blockLen] — is still read (a column written
// under it has [flagBlocked] set but not [flagFramed]), so existing parts read unchanged; the writer
// only emits the framed layout.

// defaultCompressBlockBytes is the minimum uncompressed bytes packed into one compression frame of a
// block-framed column (ClickHouse's min_compress_block_size default). At the 1024-row decode granule
// a timestamp stream is ~1.6 KB, so a frame gathers tens of granules' worth of context.
const defaultCompressBlockBytes = 64 << 10

// encodeBlocked serializes c as a block-framed column: each blockRows-row granule is codec-encoded
// (codec, with the decimal precision budget for CodecDecimal), consecutive granules are packed into
// compression frames of at least compressBytes and compressed per frame, all preceded by the
// directory. blockRows must be > 0; compressBytes ≤ 0 selects [defaultCompressBlockBytes].
func encodeBlocked(
	c Column, codec chunk.Codec, budget uint8, comp *compress.Compressor, blockRows, compressBytes int,
) ([]byte, error) {
	acc, err := accumulateColumn(c, codec, budget, comp, blockRows, compressBytes)
	if err != nil {
		return nil, err
	}

	return acc.finishBuffered(blockRows, nil), nil
}

func accumulateColumn(
	c Column, codec chunk.Codec, budget uint8, comp *compress.Compressor, blockRows, compressBytes int,
) (*blockAccum, error) {
	if codec == chunk.CodecFloatGroups {
		var enc chunk.FloatGroupEncoder
		var ends []int
		return accumulateBlocked(c.rows(), comp, blockRows, compressBytes, func(dst []byte, lo, hi int) ([]byte, error) {
			ends = floatGroupRange(ends[:0], c.FloatGroupEnds, lo, hi)
			return enc.Encode(dst, c.Float64[lo:hi], ends)
		})
	}
	return accumulateBlocked(c.rows(), comp, blockRows, compressBytes,
		func(dst []byte, lo, hi int) ([]byte, error) {
			return appendBlockStream(dst, c, codec, budget, lo, hi)
		})
}

// encodeBlockedWith is [encodeBlocked] over an arbitrary per-granule stream builder, under the
// leading-directory layout.
func encodeBlockedWith(
	n int, comp *compress.Compressor, blockRows, compressBytes int,
	appendStream func(dst []byte, lo, hi int) ([]byte, error),
) ([]byte, error) {
	acc, err := accumulateBlocked(n, comp, blockRows, compressBytes, appendStream)
	if err != nil {
		return nil, err
	}

	return acc.finishBuffered(blockRows, nil), nil
}

// accumulateBlocked packs n rows' granule streams, built by appendStream, into sealed compression
// frames: the layout-independent half of a framed column, whose directory and dictionary the caller
// places.
func accumulateBlocked(
	n int, comp *compress.Compressor, blockRows, compressBytes int,
	appendStream func(dst []byte, lo, hi int) ([]byte, error),
) (*blockAccum, error) {
	if blockRows <= 0 {
		return nil, errors.Errorf("block: blockRows must be > 0, got %d", blockRows)
	}

	acc := newBlockAccum(comp, compressBytes)

	for lo := 0; lo < n; lo += blockRows {
		hi := min(lo+blockRows, n)

		if err := acc.addGranule(func(dst []byte) ([]byte, error) { return appendStream(dst, lo, hi) }); err != nil {
			return nil, err
		}
	}

	if err := acc.seal(); err != nil {
		return nil, err
	}

	return acc, nil
}

// appendBlockStream codec-encodes c's rows [lo,hi) onto dst as a single chunk stream: the per-row
// sequential codecs (DoD/T64 int64, Gorilla/decimal float64) and the bytes codecs, each granule
// carrying its own dictionary. Other codecs error.
func appendBlockStream(dst []byte, c Column, codec chunk.Codec, budget uint8, lo, hi int) ([]byte, error) {
	switch {
	case c.Kind == KindInt64 && codec == chunk.CodecDoD:
		return chunk.EncodeTimestamps(dst, c.Int64[lo:hi]), nil
	case c.Kind == KindInt64 && codec == chunk.CodecDoDScaled:
		return chunk.EncodeTimestampsScaled(dst, c.Int64[lo:hi]), nil
	case c.Kind == KindInt64 && codec == chunk.CodecAdaptiveTimestamps:
		return chunk.EncodeTimestampsAdaptive(dst, c.Int64[lo:hi])
	case c.Kind == KindInt64 && codec == chunk.CodecT64:
		return chunk.EncodeIntsT64(dst, c.Int64[lo:hi]), nil
	case c.Kind == KindFloat64 && codec == chunk.CodecGorilla:
		return chunk.EncodeFloats(dst, c.Float64[lo:hi]), nil
	case c.Kind == KindFloat64 && codec == chunk.CodecDecimal:
		return chunk.EncodeFloatsDecimal(dst, c.Float64[lo:hi], decimalPrecision(budget)), nil
	case c.Kind == KindBytes && codec == chunk.CodecDict:
		if c.bytesBlobForm() {
			return chunk.EncodeBytesBlobRange(dst, c.BytesBlob, c.BytesOffsets, lo, hi), nil
		}

		if c.bytesSplitForm() {
			return chunk.EncodeBytesDictRange(dst, c.BytesDict, c.BytesIDs, lo, hi), nil
		}

		return chunk.EncodeBytes(dst, c.Bytes[lo:hi]), nil
	case c.Kind == KindBytes && codec == chunk.CodecBytesRaw:
		if c.bytesBlobForm() {
			return chunk.EncodeBytesRawBlobRange(dst, c.BytesBlob, c.BytesOffsets, lo, hi), nil
		}

		return chunk.EncodeBytesRaw(dst, c.Bytes[lo:hi]), nil
	default:
		return nil, errors.Errorf("block: codec %s for kind %s is not blockable", codec, c.Kind)
	}
}

// decimalPrecision maps a lossy precision budget (0 ⇒ lossless) to the bit count the scaled-decimal
// codec takes, mirroring the unblocked path (which uses [decimalPrecisionLossless] for lossless).
func decimalPrecision(budget uint8) uint8 {
	if budget == 0 || budget >= decimalPrecisionLossless {
		return decimalPrecisionLossless
	}

	return budget
}

// blockDir is a parsed block directory: the compression frames' byte spans within the data region
// and, for the framed layout, each granule's span within its (decompressed) frame. In the legacy
// layout every granule is its own frame, so the per-granule spans are absent (gFrame is nil) and a
// granule's stream is the whole decompressed frame.
type blockDir struct {
	blockRows        int
	rowStarts        []int64
	minKeys, maxKeys []int64
	chunks           *chunkGeometry
	granules         int
	frameOff         []int64  // cumulative byte offsets into data; len == nFrames+1
	frameCRC         []uint32 // per frame: CRC32C over its compressed bytes; nil when unchecked
	gFrame           []int32  // per granule: owning frame; nil in the legacy layout
	gOff             []int32  // per granule: byte offset within the decompressed frame
	gLen             []int32  // per granule: byte length within the decompressed frame
	// frameRaw is each frame's decompressed length, the sum of its granules' lengths: the exact
	// size its decompression is held to. nil in the legacy layout, whose frames are held to
	// legacyMax instead (unlimited when negative).
	frameRaw  []int32
	legacyMax int64

	// col names the column in checksum errors, which otherwise report a frame index against no
	// column at all.
	col string

	// The frames themselves, either resident (data) or fetched per frame from the backend (src).
	// Exactly one is set; dataOff is the data region's offset within the object, meaningful to src.
	data    []byte
	src     *frameSource
	dataOff int64
}

// nBlocks returns the number of decode granules.
func (d blockDir) nBlocks() int { return d.granules }

// frame returns frame f's raw (still compressed) bytes: a view into the resident object, or a
// ranged read of just that frame.
func (d blockDir) frame(f int) ([]byte, error) {
	lo, hi := d.frameOff[f], d.frameOff[f+1]

	var (
		raw []byte
		err error
	)

	if d.src == nil {
		raw = d.data[lo:hi]
	} else if raw, err = d.src.frame(f, lo, hi-lo); err != nil {
		return nil, err
	}

	if d.frameCRC == nil {
		return raw, nil
	}

	if got := crc32.Checksum(raw, castagnoli); got != d.frameCRC[f] {
		return nil, errors.Wrapf(ErrCorrupt, "column %q frame %d: checksum %08x, want %08x",
			d.col, f, got, d.frameCRC[f])
	}

	return raw, nil
}

// decompress decompresses frame f's raw bytes into dst, held to the frame's recorded size. keep
// says the caller holds the result past the walk, which must then carry no decode slack.
func (d blockDir) decompress(comp *compress.Compressor, dst []byte, f int, raw []byte, keep bool) ([]byte, error) {
	limit, exact := d.legacyMax, false
	if d.frameRaw != nil {
		limit, exact = int64(d.frameRaw[f]), true
	}

	decode := decompressBounded
	if keep {
		decode = decompressKept
	}

	var timing *obs.FetchTrace
	if d.src != nil && d.src.timing != nil && comp != nil && comp.Algorithm() != compress.AlgorithmNone {
		timing = d.src.timing
	}
	started := timing.Start()
	out, err := decode(comp, dst, raw, limit, exact)
	timing.FrameDecompressed(started)
	if err != nil {
		return nil, errors.Wrapf(err, "decompress frame %d", f)
	}

	return out, nil
}

// residentBytes is what the parsed directory holds.
func (d blockDir) residentBytes() int64 {
	var chunks int64
	if d.chunks != nil {
		chunks = d.chunks.bytes()
	}
	return chunks + 8*int64(len(d.frameOff)) + 4*int64(len(d.frameCRC)+len(d.frameRaw)) +
		4*int64(len(d.gFrame)+len(d.gOff)+len(d.gLen)) + 8*int64(len(d.rowStarts)+len(d.minKeys)+len(d.maxKeys))
}

// frameOf returns the frame holding granule g.
func (d blockDir) frameOf(g int) int {
	if d.gFrame == nil {
		return g
	}

	return int(d.gFrame[g])
}

// granuleStream slices granule g's codec stream out of its already-decompressed frame.
func (d blockDir) granuleStream(g int, frame []byte) ([]byte, error) {
	if d.gFrame == nil {
		return frame, nil
	}

	lo, hi := int(d.gOff[g]), int(d.gOff[g])+int(d.gLen[g])
	if hi > len(frame) {
		return nil, errors.Wrapf(ErrCorrupt, "granule %d span [%d,%d) past frame %d", g, lo, hi, len(frame))
	}

	return frame[lo:hi], nil
}

// footerLenBytes is the fixed little-endian uint32 closing a footer-directory column, giving the
// directory's byte length so a reader can find its start from the object's end.
const footerLenBytes = 4

// dirCheck is what a directory must agree with beyond its own bytes.
type dirCheck struct {
	rows, maxBlockRows int
	timeBounds         bool
	timeRange          bool
	minTime, maxTime   int64
	compactDir         bool
	pagedDir           bool
	pageChunks         int
	dirComp            *compress.Compressor
	checked            bool
	// sizing is the manifest's record of the directory, nil when it keeps none. Counts are compared
	// before any array is allocated, so a directory cannot claim more than the manifest charged.
	sizing *ColumnSizing
	// rawMax plus rawPerGranule per granule bounds the frames' decompressed total; unlimited when
	// rawMax is negative.
	rawMax, rawPerGranule int64
}

func newDirCheck(desc ColumnDesc, lim decodeLimits) dirCheck {
	chk := dirCheck{
		checked: desc.Checked, pagedDir: desc.PagedDir, rawMax: lim.frames, rawPerGranule: lim.framesPerGranule,
		rows: lim.rows, maxBlockRows: desc.MaxBlockRows, timeBounds: desc.TimeBounds, compactDir: desc.CompactDir,
		timeRange: desc.TimeBounds, minTime: desc.MinInt64, maxTime: desc.MaxInt64,
	}
	if desc.HasSizing {
		sz := desc.Sizing
		chk.sizing = &sz
	}

	return chk
}

// dirLen checks a directory's encoded length against the manifest's record of it.
func (c dirCheck) dirLen(n int) error {
	if c.sizing != nil && int64(n) != c.sizing.DirLen {
		return errors.Wrapf(ErrCorrupt, "block dir of %d bytes, the manifest says %d", n, c.sizing.DirLen)
	}

	return nil
}

// parseBlockDir reads the directory from a blocked column object, selecting the layout desc records.
// It bounds-checks every field against the object length so a corrupt object errors rather than
// panics.
func parseBlockDir(object []byte, desc ColumnDesc) (blockDir, error) {
	return parseBlockDirWith(object, desc, columnLimits(desc, 0, 0))
}

func parseBlockDirWith(object []byte, desc ColumnDesc, lim decodeLimits) (blockDir, error) {
	return parseBlockDirUsing(object, desc, lim, nil)
}

func parseBlockDirUsing(object []byte, desc ColumnDesc, lim decodeLimits, comp *compress.Compressor) (blockDir, error) {
	var (
		d   blockDir
		err error
	)

	chk := newDirCheck(desc, lim)
	chk.dirComp = comp
	if chk.compactDir && chk.dirComp == nil {
		chk.dirComp = compactDirCompressor(nil)
	}

	switch {
	case desc.TrailerDict:
		d, err = parseTrailerDir(object, desc, chk)
	case desc.Footer:
		d, err = parseFooterDir(object, chk)
	case desc.Framed:
		d, err = parseFramedDir(object, chk)
	default:
		// The legacy one-compressed-block-per-granule layout predates the checksums and no writer
		// emits it, so a directory in that form never carries them.
		d, err = parseLegacyDir(object, lim.stream)
	}

	if err != nil {
		return blockDir{}, err
	}

	d.col = desc.Name

	return d, nil
}

// parseFooterDir parses a column whose frames lead and whose directory trails:
//
//	[frame0][frame1]…[directory][uint32 dirLen]
//
// The directory bytes are the frame-packed ones [parseFramedDir] reads — including their trailing
// checksum, which dirLen counts — so the two layouts differ only in where the reader finds them and
// where each frame's offset is measured from.
func parseFooterDir(object []byte, chk dirCheck) (blockDir, error) {
	if len(object) < footerLenBytes {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir footer truncated")
	}

	end := len(object) - footerLenBytes

	dirLen := int(binary.LittleEndian.Uint32(object[end:]))
	if dirLen > end {
		return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir footer len %d exceeds object", dirLen)
	}

	dataEnd := end - dirLen

	return parseFramedDirAt(object[dataEnd:end], object[:dataEnd], chk)
}

// parseTrailerDir parses a trailer-dictionary column's directory: the footer layout with the
// dictionary region between the frames and the directory, where the manifest places it.
func parseTrailerDir(object []byte, desc ColumnDesc, chk dirCheck) (blockDir, error) {
	regionEnd := desc.DictOff + desc.DictLen
	if regionEnd > int64(len(object))-footerLenBytes {
		return blockDir{}, errors.Wrapf(ErrCorrupt,
			"trailer dictionary [%d,+%d) past object %d", desc.DictOff, desc.DictLen, len(object))
	}

	end := len(object) - footerLenBytes
	if dirLen := int64(binary.LittleEndian.Uint32(object[end:])); dirLen != int64(end)-regionEnd {
		return blockDir{}, errors.Wrapf(ErrCorrupt,
			"block dir footer len %d, the trailer leaves %d", dirLen, int64(end)-regionEnd)
	}

	return parseFramedDirAt(object[regionEnd:end], object[:desc.DictOff], chk)
}

// dirCursor reads the uvarint fields of a block directory, tracking the read position and turning a
// malformed field into an [ErrCorrupt] error.
type dirCursor struct {
	object []byte
	pos    int
	// dataMax bounds the frames' total compressed length. It is not len(object) in general: under
	// the footer layout the cursor reads a directory that is a fraction of the bytes it describes.
	dataMax int64
}

// u32 reads a fixed little-endian uint32 (a frame checksum).
func (c *dirCursor) u32(what string) (uint32, error) {
	if c.pos+dirCRCBytes > len(c.object) {
		return 0, errors.Wrapf(ErrCorrupt, "block dir %s", what)
	}

	v := binary.LittleEndian.Uint32(c.object[c.pos:])
	c.pos += dirCRCBytes

	return v, nil
}

func (c *dirCursor) uvarint(what string) (uint64, error) {
	v, n := binary.Uvarint(c.object[c.pos:])
	if n <= 0 {
		return 0, errors.Wrapf(ErrCorrupt, "block dir %s", what)
	}

	c.pos += n

	return v, nil
}

// parseFramedDir parses the frame-packed directory leading the frames it describes (see the layout
// comment above).
func parseFramedDir(object []byte, chk dirCheck) (blockDir, error) {
	if chk.compactDir {
		if chk.sizing == nil || chk.sizing.DirLen <= 0 || chk.sizing.DirLen > int64(len(object)) {
			return blockDir{}, errors.Wrap(ErrCorrupt, "compact directory length")
		}
		n := int(chk.sizing.DirLen)
		d, err := parseDetachedDir(object[:n], int64(len(object)-n), chk)
		if err != nil {
			return blockDir{}, err
		}
		d.data = object[n:]
		return d, nil
	}

	d, pos, total, err := parseFramedDirFields(object, int64(len(object)), chk)
	if err != nil {
		return blockDir{}, err
	}

	if chk.checked {
		if err := verifyDirCRC(object, pos); err != nil {
			return blockDir{}, err
		}

		pos += dirCRCBytes
	}

	if err := chk.dirLen(pos); err != nil {
		return blockDir{}, err
	}

	if total > int64(len(object)-pos) {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir data exceeds object")
	}

	d.data = object[pos : pos+int(total)]

	return d, nil
}

// dirCRCBytes is the fixed little-endian CRC32C closing a checked column's directory fields.
const dirCRCBytes = 4

// verifyDirCRC checks the directory checksum sitting immediately after the fields at dir[:pos].
func verifyDirCRC(dir []byte, pos int) error {
	if pos+dirCRCBytes > len(dir) {
		return errors.Wrap(ErrCorrupt, "block dir truncated before its checksum")
	}

	want := binary.LittleEndian.Uint32(dir[pos:])
	if got := crc32.Checksum(dir[:pos], castagnoli); got != want {
		return errors.Wrapf(ErrCorrupt, "block dir checksum %08x, want %08x", got, want)
	}

	return nil
}

// parseFramedDirAt parses the same directory read out of a separate region — the footer layout,
// where dir trails the frames in data rather than leading them. The frames' lengths must account for
// data exactly: a directory describing fewer bytes than the object holds is as corrupt as one
// describing more.
func parseFramedDirAt(dir, data []byte, chk dirCheck) (blockDir, error) {
	d, err := parseDetachedDir(dir, int64(len(data)), chk)
	if err != nil {
		return blockDir{}, err
	}

	d.data = data

	return d, nil
}

// parseDetachedDir parses a directory held apart from the frameBytes of frames it describes,
// requiring it to span dir exactly and the frames to total frameBytes.
func parseDetachedDir(dir []byte, frameBytes int64, chk dirCheck) (blockDir, error) {
	if chk.pagedDir {
		return parseMetricPages(dir, frameBytes, chk)
	}
	if chk.compactDir {
		return parseCompactDir(dir, frameBytes, chk)
	}

	d, pos, total, err := parseFramedDirFields(dir, frameBytes, chk)
	if err != nil {
		return blockDir{}, err
	}

	if chk.checked {
		if err := verifyDirCRC(dir, pos); err != nil {
			return blockDir{}, err
		}

		pos += dirCRCBytes
	}

	if pos != len(dir) {
		return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir footer has %d trailing bytes", len(dir)-pos)
	}

	if err := chk.dirLen(pos); err != nil {
		return blockDir{}, err
	}

	if total != frameBytes {
		return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir frames total %d, want %d", total, frameBytes)
	}

	return d, nil
}

// parseFramedDirFields reads the frame-packed directory fields out of dir, returning the parsed
// directory (without its data), the byte position just past the fields, and the frames' total
// compressed length. dataMax bounds that total — the byte count available to the frames, which is
// the object itself in the leading layout and the region before the directory in the footer one.
func parseFramedDirFields(dir []byte, dataMax int64, chk dirCheck) (blockDir, int, int64, error) {
	c := dirCursor{object: dir, dataMax: dataMax}

	nGranules64, err := c.uvarint("nGranules")
	if err != nil {
		return blockDir{}, 0, 0, err
	}

	blockRows64, err := c.uvarint("blockRows")
	if err != nil {
		return blockDir{}, 0, 0, err
	}

	if blockRows64 == 0 {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "block dir blockRows is 0")
	}
	if chk.maxBlockRows > 0 && blockRows64 != uint64(chk.maxBlockRows) {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "variable chunk row cap differs from manifest")
	}

	nFrames64, err := c.uvarint("nFrames")
	if err != nil {
		return blockDir{}, 0, 0, err
	}

	// Every granule and frame costs at least one directory byte, so neither count can exceed the
	// directory length — the guard that keeps a corrupt count from driving a huge allocation.
	if nGranules64 > uint64(len(dir)) || nFrames64 > uint64(len(dir)) {
		return blockDir{}, 0, 0, errors.Wrapf(ErrCorrupt, "block dir counts %d/%d exceed object", nGranules64, nFrames64)
	}

	if sz := chk.sizing; sz != nil && (nGranules64 != uint64(sz.NumGranules) || nFrames64 != uint64(sz.NumFrames)) {
		return blockDir{}, 0, 0, errors.Wrapf(ErrCorrupt, "block dir counts %d/%d, the manifest says %d/%d",
			nGranules64, nFrames64, sz.NumGranules, sz.NumFrames)
	}

	if chk.pageChunks > 0 && (nGranules64 != uint64(chk.pageChunks) || nFrames64 != nGranules64) {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "metric directory page chunk count")
	}

	nGranules, nFrames := int(nGranules64), int(nFrames64)

	// Frame offsets are object-relative. Only within-frame indexes fit in 32 bits.
	slots := nFrames
	if chk.maxBlockRows == 0 {
		slots += 3 * nGranules
	}
	buf := make([]int32, slots)
	d := blockDir{
		blockRows: int(blockRows64),
		granules:  nGranules,
		frameOff:  make([]int64, nFrames+1),
		frameRaw:  buf[:nFrames],
		legacyMax: unlimited,
	}

	if chk.maxBlockRows == 0 {
		d.gFrame = buf[nFrames : nFrames+nGranules]
		d.gOff = buf[nFrames+nGranules : nFrames+2*nGranules]
		d.gLen = buf[nFrames+2*nGranules:]
	} else if nFrames != nGranules {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "chunks must use independent frames")
	}
	if chk.checked {
		d.frameCRC = make([]uint32, nFrames)
	}

	total, err := readFrameTable(&c, &d, nFrames, chk.sizing)
	if err != nil {
		return blockDir{}, 0, 0, err
	}

	if err := readGranuleLens(&c, &d, chk); err != nil {
		return blockDir{}, 0, 0, err
	}
	if chk.maxBlockRows > 0 {
		if err := readChunkRows(&c, &d, chk); err != nil {
			return blockDir{}, 0, 0, err
		}
	}

	return d, c.pos, total, nil
}

// readFrameTable reads the per-frame (granule count, compressed length) pairs, filling d.frameOff and
// d.gFrame, and returns the frames' total compressed byte length.
func readFrameTable(c *dirCursor, d *blockDir, nFrames int, sz *ColumnSizing) (int64, error) {
	var total int64
	g, largest := 0, uint64(0)

	for f := range nFrames {
		count, err := c.uvarint("frame granules")
		if err != nil {
			return 0, err
		}

		clen, err := c.uvarint("frame len")
		if err != nil {
			return 0, err
		}

		if d.frameCRC != nil {
			sum, err := c.u32("frame crc")
			if err != nil {
				return 0, err
			}

			d.frameCRC[f] = sum
		}

		if count > uint64(d.granules) || g+int(count) > d.granules {
			return 0, errors.Wrapf(ErrCorrupt, "frame %d granule count %d overruns", f, count)
		}

		if d.gFrame == nil {
			if count != 1 {
				return 0, errors.Wrap(ErrCorrupt, "chunks share a compression frame")
			}
			g++
		} else {
			for range count {
				d.gFrame[g] = int32(f)
				g++
			}
		}

		// Check against the remaining bytes before adding a length from disk.
		if c.dataMax < total || clen > uint64(c.dataMax-total) {
			return 0, errors.Wrapf(ErrCorrupt, "frame %d data exceeds object", f)
		}

		largest = max(largest, clen)
		total += int64(clen)
		d.frameOff[f+1] = total
	}

	if g != d.granules {
		return 0, errors.Wrapf(ErrCorrupt, "block dir frames hold %d granules, want %d", g, d.granules)
	}

	if sz != nil && largest != uint64(sz.MaxFrameBytes) {
		return 0, errors.Wrapf(ErrCorrupt, "largest frame %d bytes, the manifest says %d", largest, sz.MaxFrameBytes)
	}

	return total, nil
}

// readGranuleLens reads the per-granule stream lengths and turns them into (offset, length) spans
// within each granule's decompressed frame, and each frame's decompressed length. Requires d.gFrame
// to be filled.
func readGranuleLens(c *dirCursor, d *blockDir, chk dirCheck) error {
	var (
		off, prevFrame           = int32(0), int32(-1)
		total, maxGran, maxFrame int64
	)

	rawMax := chk.rawMax
	if rawMax >= 0 {
		rawMax = satAdd(rawMax, satMul(chk.rawPerGranule, int64(d.granules)))
	}

	for i := range d.granules {
		l, err := c.uvarint("granule len")
		if err != nil {
			return err
		}

		// A granule length is measured in the *decompressed* frame, so it is not bounded by the
		// object; only the running offset is bounded here, and [blockDir.granuleStream] checks the
		// resulting span against the frame it actually decompressed.
		if f := int32(d.frameOf(i)); f != prevFrame {
			off, prevFrame = 0, f
		}

		// The running offset is an int32 like the spans it fills; a corrupt directory whose lengths
		// sum past that would wrap negative and panic the slice in [blockDir.granuleStream].
		if int64(off)+int64(l) > math.MaxInt32 {
			return errors.Wrapf(ErrCorrupt, "granule %d offset overflows", i)
		}

		if d.gFrame != nil {
			d.gOff[i], d.gLen[i] = off, int32(l)
		}
		off += int32(l)
		d.frameRaw[prevFrame] = off

		total += int64(l)
		maxGran, maxFrame = max(maxGran, int64(l)), max(maxFrame, int64(off))

		if sz := chk.sizing; sz != nil && (maxGran > sz.MaxGranuleRaw || maxFrame > sz.MaxFrameRaw) {
			return errors.Wrapf(ErrCorrupt, "granule %d: a granule of %d or frame of %d bytes past the manifest's %d/%d",
				i, l, off, sz.MaxGranuleRaw, sz.MaxFrameRaw)
		}

		if rawMax >= 0 && total > rawMax {
			return errors.Wrapf(ErrCorrupt, "granules decompress to over %d bytes", rawMax)
		}
	}

	if sz := chk.sizing; sz != nil &&
		(total != sz.StreamRaw || maxGran != sz.MaxGranuleRaw || maxFrame != sz.MaxFrameRaw) {
		return errors.Wrapf(ErrCorrupt,
			"granules total %d (largest %d, frame %d), the manifest says %d (%d, %d)",
			total, maxGran, maxFrame, sz.StreamRaw, sz.MaxGranuleRaw, sz.MaxFrameRaw)
	}

	return nil
}

// parseLegacyDir parses the pre-framing directory, where each granule is its own compressed block:
// [uvarint nBlocks][uvarint blockRows][nBlocks × uvarint blockLen] followed by the blocks. Its
// blocks record no decompressed size, so each is held to frameMax.
func parseLegacyDir(object []byte, frameMax int64) (blockDir, error) {
	nBlocks64, n := binary.Uvarint(object)
	if n <= 0 {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir nBlocks")
	}

	pos := n

	blockRows64, n := binary.Uvarint(object[pos:])
	if n <= 0 {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir blockRows")
	}

	if blockRows64 == 0 {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir blockRows is 0")
	}

	pos += n

	nBlocks := int(nBlocks64)
	// Each block length is ≥1 byte of directory, so the count cannot exceed the object length.
	if nBlocks64 > uint64(len(object)) {
		return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir nBlocks %d exceeds object", nBlocks64)
	}

	offsets := make([]int64, nBlocks+1)

	total := 0

	for i := range nBlocks {
		l64, n := binary.Uvarint(object[pos:])
		if n <= 0 {
			return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir len %d", i)
		}

		pos += n

		if l64 > uint64(len(object)-total) {
			return blockDir{}, errors.Wrapf(ErrCorrupt, "block dir data %d exceeds object", i)
		}

		total += int(l64)
		offsets[i+1] = int64(total)
	}

	if total > len(object)-pos {
		return blockDir{}, errors.Wrap(ErrCorrupt, "block dir data exceeds object")
	}

	return blockDir{
		blockRows: int(blockRows64),
		granules:  nBlocks,
		frameOff:  offsets,
		legacyMax: frameMax,
		data:      object[pos : pos+total],
	}, nil
}

// blockStreams decompresses granules of a blocked column, caching the last decompressed frame. Since
// a frame holds many consecutive granules, a caller walking granules in order (every read path does:
// whole-column decode, a row range, a sorted block set, a cursor) decompresses each frame once.
// Not safe for concurrent use; one instance serves one decode walk.
type blockStreams struct {
	dir   blockDir
	comp  *compress.Compressor
	frame int    // index of the frame in buf, -1 when empty
	buf   []byte // the decompressed frame
	// pooled marks a buffer from [walkBufs] that returns there, so it may keep decode slack.
	pooled bool
	// Scans budget space for Zstd output slack in their private frame buffer.
	keepFrameSlack bool
}

func newBlockStreams(dir blockDir, comp *compress.Compressor) blockStreams {
	return blockStreams{dir: dir, comp: comp, frame: -1}
}

// maxPooledFrameBuf caps the buffers [walkBufs] keeps: a frame is 64 KiB by default, and an
// outsized one is not worth holding until the next collection.
const maxPooledFrameBuf = 4 << 20

// walkBufs recycles the frame buffers of walks that copy out what they decode. A bounded zstd
// decode needs a block of slack past the frame, which a fresh buffer per walk would allocate and
// zero every time.
var walkBufs sync.Pool

// newWalkStreams is [newBlockStreams] with a recycled buffer; the walk must [blockStreams.release]
// it and must not let anything it returns alias a frame.
func newWalkStreams(dir blockDir, comp *compress.Compressor) blockStreams {
	s := newBlockStreams(dir, comp)
	s.buf, s.pooled = getWalkBuf(), true

	return s
}

func (s *blockStreams) release() {
	putWalkBuf(s.buf)
	s.buf, s.frame = nil, -1
}

func getWalkBuf() []byte {
	if p, ok := walkBufs.Get().(*[]byte); ok {
		return *p
	}

	return nil
}

func putWalkBuf(buf []byte) {
	if buf != nil && cap(buf) <= maxPooledFrameBuf {
		buf = buf[:0]
		walkBufs.Put(&buf)
	}
}

// granule returns granule g's codec stream. The result aliases the cached frame buffer and stays
// valid until the next call that crosses a frame boundary.
func (s *blockStreams) granule(g int) ([]byte, error) {
	f := s.dir.frameOf(g)
	if f != s.frame {
		buf, err := s.loadFrame(f)
		if err != nil {
			return nil, err
		}

		s.buf, s.frame = buf, f
	}

	return s.dir.granuleStream(g, s.buf)
}

func (s *blockStreams) loadFrame(f int) ([]byte, error) {
	// A pooled walk returns its frame buffer to scratch storage when it finishes.
	if src := s.dir.src; !s.pooled && src != nil && src.cache != nil && s.comp != nil && s.comp.Algorithm() != compress.AlgorithmNone {
		return s.cachedFrame(src, f)
	}
	raw, err := s.dir.frame(f)
	if err != nil {
		return nil, errors.Wrapf(err, "frame %d", f)
	}
	return s.dir.decompress(s.comp, s.buf, f, raw, !s.pooled && !s.keepFrameSlack)
}

// decodeBlockedBytes decodes a block-framed bytes column into one merged [chunk.DictColumn]. blocks
// selects the granules to decode, in ascending order; nil decodes the whole column.
//
// Unlike the int64/float64 paths this cannot decode into a preallocated destination: each granule
// carries its own dictionary, so the ids only become comparable after [chunk.DictMerger] remaps
// them into a shared one.
func decodeBlockedBytes(
	dir blockDir, comp *compress.Compressor, rows int, blocks []int, sd sharedDict,
) (*chunk.DictColumn, error) {
	// A nil selection means the whole column; materializing it lets the whole-column decode take the
	// same shared-dictionary fast path a pruned one does.
	if blocks == nil {
		blocks = make([]int, dir.nBlocks())
		for i := range blocks {
			blocks[i] = i
		}
	}

	if sd.on {
		if col, ok, err := decodeSharedIDs(dir, comp, rows, blocks, sd, false); err != nil {
			return nil, err
		} else if ok {
			return col, nil
		}
	}

	w := newBytesWalk(dir, comp, rows, blocks, sd)

	for _, g := range blocks {
		if err := w.decode(g); err != nil {
			w.merger.Reset()

			return nil, err
		}
	}

	out := w.merger.Build()
	if out.Len() != w.want {
		return nil, errors.Wrapf(ErrCorrupt, "merged %d rows, want %d", out.Len(), w.want)
	}

	return out, nil
}

// decodeBlockedBytesScatter is [decodeBlockedBytes] placing each granule at its own row offset, so
// the result spans the whole column and part row indices stay valid through a pruned decode.
func decodeBlockedBytesScatter(
	dir blockDir, comp *compress.Compressor, rows int, blocks []int, sd sharedDict,
) (*chunk.DictColumn, error) {
	if sd.on {
		if col, ok, err := decodeSharedIDs(dir, comp, rows, blocks, sd, true); err != nil {
			return nil, err
		} else if ok {
			return col, nil
		}
	}

	w := newBytesWalk(dir, comp, rows, blocks, sd)
	w.scatter = true
	w.merger.Scatter(rows)

	for _, g := range blocks {
		if err := w.decode(g); err != nil {
			w.merger.Reset()

			return nil, err
		}
	}

	out := w.merger.Build()
	if out.Len() != rows {
		return nil, errors.Wrapf(ErrCorrupt, "scattered %d rows, want %d", out.Len(), rows)
	}

	return out, nil
}

// bytesWalk carries the state of one decode walk over a block-framed bytes column: the current
// decompressed frame and the merge accumulating the granules decoded so far.
//
// The merged column's entries alias the decoded frames, so every frame the walk touches stays live
// until the column dies. They are decoded back to back into one arena sized to their recorded total
// plus one decoder slack: decoding each into its own buffer would retain the slack a bounded zstd
// decode needs once per frame — about three times the column at 64 KiB frames.
type bytesWalk struct {
	dir  blockDir
	comp *compress.Compressor
	rows int
	sd   sharedDict

	merger   chunk.DictMerger
	arena    []byte
	slack    int
	frameBuf []byte
	curFrame int
	want     int
	scatter  bool
}

func newBytesWalk(dir blockDir, comp *compress.Compressor, rows int, blocks []int, sd sharedDict) *bytesWalk {
	w := &bytesWalk{dir: dir, comp: comp, rows: rows, sd: sd, curFrame: -1, slack: comp.OutputSlack()}

	if dir.frameRaw == nil {
		return w
	}

	total, last := int64(0), -1

	for _, g := range blocks {
		if g < 0 || g >= dir.nBlocks() {
			continue // decode reports it
		}

		if f := dir.frameOf(g); f != last {
			total += int64(dir.frameRaw[f])
			last = f
		}
	}

	if total > 0 {
		w.arena = make([]byte, 0, int(total)+w.slack)
	}

	return w
}

// frame returns granule g's codec stream, decompressing its frame if it is not the current one.
func (w *bytesWalk) frame(g int) ([]byte, error) {
	if f := w.dir.frameOf(g); f != w.curFrame {
		raw, err := w.dir.frame(f)
		if err != nil {
			return nil, errors.Wrapf(err, "frame %d", f)
		}

		// A frame the arena was not sized for (an unordered selection revisiting one) decodes on
		// its own.
		var dst []byte
		if n := len(w.arena); f < len(w.dir.frameRaw) && cap(w.arena)-n >= int(w.dir.frameRaw[f])+w.slack {
			dst = w.arena[n : n : n+int(w.dir.frameRaw[f])+w.slack]
		}

		buf, err := w.dir.decompress(w.comp, dst, f, raw, true)
		if err != nil {
			return nil, err
		}

		if dst != nil {
			w.arena = w.arena[:len(w.arena)+len(buf)]
		}

		w.frameBuf, w.curFrame = buf, f
	}

	return w.dir.granuleStream(g, w.frameBuf)
}

// decode appends granule g's rows to the walk's merge.
func (w *bytesWalk) decode(g int) error {
	if g < 0 || g >= w.dir.nBlocks() {
		return errors.Errorf("block: block %d out of range [0,%d)", g, w.dir.nBlocks())
	}

	lo, hi := w.dir.span(g, w.rows)
	if lo >= w.rows {
		return errors.Wrapf(ErrCorrupt, "block %d start %d past rows %d", g, lo, w.rows)
	}

	stream, err := w.frame(g)
	if err != nil {
		return err
	}

	n := hi - lo

	if w.sd.on {
		ids, width, self, err := w.sd.granule(stream, n)
		if err != nil {
			return errors.Wrapf(err, "decode block %d", g)
		}

		if !self {
			w.appendShared(ids, width, n, lo)

			return nil
		}

		stream = ids
	}

	var dc chunk.DictColumn

	if _, err := dc.DecodeBytes(stream); err != nil {
		return errors.Wrapf(err, "decode block %d", g)
	}

	if dc.Len() != n {
		return errors.Wrapf(ErrCorrupt, "block %d decoded %d rows, want %d", g, dc.Len(), n)
	}

	w.want += n

	if w.scatter {
		w.merger.AppendAt(&dc, lo)
	} else {
		w.merger.Append(&dc)
	}

	return nil
}

// appendShared appends a granule of ids into the column dictionary through the merge's one-time
// seed of it. Handing the merge the dictionary per granule instead costs a hash probe per entry per
// granule. lo is the granule's first row, used in scatter mode.
func (w *bytesWalk) appendShared(ids []byte, width, rows, lo int) {
	w.merger.SeedShared(w.sd.entries)

	if w.scatter {
		w.merger.AppendSharedAt(ids, width, rows, lo)
	} else {
		w.merger.AppendShared(ids, width, rows)
	}

	w.want += rows
}

// decodeFunc decodes one column stream, which must hold exactly rows values.
type decodeFunc[T any] func(dst []T, src []byte, rows int) ([]T, int, error)

// rowsUnchecked adapts a decoder whose stream bounds its own row count, so it has no use for the
// expected one; the blocked paths check the decoded length against the directory regardless.
func rowsUnchecked[T any](dec func([]T, []byte) ([]T, int, error)) decodeFunc[T] {
	return func(dst []T, src []byte, _ int) ([]T, int, error) { return dec(dst, src) }
}

// blockRowsAt returns block blk's row count in a column of rows rows, or 0 for a block past the end.
func blockRowsAt(dir blockDir, rows, blk int) int {
	lo, hi := dir.span(blk, rows)
	return max(hi-lo, 0)
}

// decodeBlockedColumn decodes every block of a blocked column into dst (sized to rows) in place: each
// block decodes directly into its row span of dst, so the whole-column path adds no per-row copy over
// the single-stream path. dec is the per-block typed decoder (DecodeTimestamps, DecodeFloats, …).
func decodeBlockedColumn[T any](
	dir blockDir, comp *compress.Compressor, rows int, dst []T, dec decodeFunc[T],
) ([]T, error) {
	out := dst[:0]
	if cap(out) < rows {
		out = make([]T, 0, rows)
	}

	out = out[:rows]

	base := 0
	streams := newWalkStreams(dir, comp)
	defer streams.release()

	for i := range dir.nBlocks() {
		stream, err := streams.granule(i)
		if err != nil {
			return nil, err
		}

		if base >= rows {
			return nil, errors.Wrapf(ErrCorrupt, "block %d start %d past rows %d", i, base, rows)
		}

		_, end := dir.span(i, rows)
		want := end - base

		// cap(out[base:]) == rows-base ≥ this block's row count (blocks partition [0,rows)), so the
		// decoder fills out[base:base+blkRows] in place without reallocating.
		sub, _, err := dec(out[base:base], stream, want)
		if err != nil {
			return nil, errors.Wrapf(err, "decode block %d", i)
		}

		// A granule shorter than the directory places there would otherwise pack the surviving rows
		// together, shifting every later row earlier — a wrong answer with no error.
		if len(sub) != want {
			return nil, errors.Wrapf(ErrCorrupt, "block %d decoded %d rows, want %d", i, len(sub), want)
		}

		base += len(sub)
	}

	return out[:base], nil
}

// decodeBlocksInto decodes the given block indices into their row spans of out (sized to rows),
// leaving rows outside those blocks untouched. It is the engine's series-skip primitive: decode only
// the blocks a query's matched series touch.
func decodeBlocksInto[T any](
	dir blockDir, comp *compress.Compressor, rows int, out []T, blocks []int, dec decodeFunc[T],
) error {
	if dec == nil {
		return errors.New("block: nil decoder")
	}

	streams := newWalkStreams(dir, comp)
	defer streams.release()

	for _, b := range blocks {
		if b < 0 || b >= dir.nBlocks() {
			return errors.Errorf("block: block %d out of range [0,%d)", b, dir.nBlocks())
		}

		lo, hi := dir.span(b, rows)
		// A corrupt/mismatched directory can place a block past the destination's row count; guard
		// before slicing out[lo:] so a bad object errors rather than panicking.
		if lo >= rows {
			return errors.Wrapf(ErrCorrupt, "block %d start %d past rows %d", b, lo, rows)
		}

		stream, err := streams.granule(b)
		if err != nil {
			return err
		}

		// cap(out[lo:]) == rows-lo ≥ this block's row count, so the decoder fills out[lo:hi] in place.
		sub, _, err := dec(out[lo:lo], stream, hi-lo)
		if err != nil {
			return errors.Wrapf(err, "decode block %d", b)
		}

		if len(sub) != hi-lo {
			return errors.Wrapf(ErrCorrupt, "block %d decoded %d rows, want %d", b, len(sub), hi-lo)
		}
	}

	return nil
}

// decodeBlockedRange decodes only the blocks spanning rows [lo,hi) and returns that row range. It is
// the seek primitive: a query touching a fraction of a column decodes a fraction of its blocks. The
// result is a view into a buffer reusing dst's capacity; lo/hi must satisfy 0 ≤ lo < hi ≤ rows.
func decodeBlockedRange[T any](
	dir blockDir, comp *compress.Compressor, rows, lo, hi int, dst []T, dec decodeFunc[T],
) ([]T, error) {
	if lo < 0 || hi <= lo {
		return nil, errors.Errorf("block: bad range [%d,%d)", lo, hi)
	}

	first := dir.blockAt(lo)
	last := dir.blockAt(hi - 1)

	if last >= dir.nBlocks() {
		return nil, errors.Wrapf(ErrCorrupt, "range [%d,%d) past blocks", lo, hi)
	}

	out := dst[:0]
	streams := newWalkStreams(dir, comp)
	defer streams.release()

	var scratch []T

	for i := first; i <= last; i++ {
		stream, err := streams.granule(i)
		if err != nil {
			return nil, err
		}

		scratch, _, err = dec(scratch, stream, blockRowsAt(dir, rows, i))
		if err != nil {
			return nil, errors.Wrapf(err, "decode block %d", i)
		}

		out = append(out, scratch...)
	}

	// out now holds rows [first*blockRows, …); slice out the requested window within it.
	base, _ := dir.span(first, rows)
	relLo := lo - base

	relHi := hi - base
	if relHi > len(out) {
		return nil, errors.Wrapf(ErrCorrupt, "range [%d,%d) past decoded rows", lo, hi)
	}

	return out[relLo:relHi], nil
}

// Decoder decodes individual blocks of a blocked column, parsing the directory once so a caller
// that decodes several blocks (e.g. a per-block cache filling its misses) does not re-parse it per
// block. Obtain one via [ColumnReader.Decoder]; it holds the column's already-read object.
type Decoder struct {
	paged      *selectedMetricPages
	activePage int
	rows       int
	kind       Kind
	codec      chunk.Codec
	i64        decodeFunc[int64]
	f64        decodeFunc[float64]

	// shared is the column's shared dictionary. Every granule that joined it carries only ids into
	// it, so it is parsed at open and resolved against here.
	shared sharedDict
	// sharedGen names the shared dictionary for the decoder's life; granules issues each decoded
	// granule's lease, and a self granule's table token, until the next decode.
	sharedGen dictOwner
	granules  dictOwner

	// streams holds the decompressed compression frame, reused across this decoder's blocks. A
	// decoder decodes its column's blocks serially (never concurrently), and each block's decoded
	// output goes to a separate destination, so the frame buffer is live only during one block's
	// decode — turning a per-block decompress into one per frame.
	streams blockStreams
	// ints is one owned T64 granule for [Decoder.Int64Cursor].
	ints []int64
}

// NumBlocks returns the column's block count.
func (d *Decoder) NumBlocks() int {
	if d.paged != nil {
		return d.paged.table.chunks
	}
	return d.streams.dir.nBlocks()
}

// BlockRows returns the column's nominal block size in rows.
func (d *Decoder) BlockRows() int { return d.streams.dir.blockRows }

// BlockSpan returns block blk's half-open row range [lo, hi) in the column.
func (d *Decoder) BlockSpan(blk int) (lo, hi int) {
	if p := d.paged; p != nil {
		dir, local, rows, err := p.forBlock(blk)
		if err != nil {
			return d.rows, d.rows
		}
		lo, hi = dir.span(local, rows)
		base := p.table.row(blk / metricPageChunks)
		return base + lo, base + hi
	}
	return d.streams.dir.span(blk, d.rows)
}

// DecodeInt64 decodes block blk into a fresh slice (for an int64 column).
func (d *Decoder) DecodeInt64(blk int) ([]int64, error) {
	return d.DecodeInt64Into(blk, nil)
}

// DecodeInt64Into decodes block blk into dst (for an int64 column), reusing dst's backing array when
// it has room for the block's rows — so a caller drawing dst from a pool decodes without allocating
// the output. Passing a nil dst is equivalent to [Decoder.DecodeInt64].
func (d *Decoder) DecodeInt64Into(blk int, dst []int64) ([]int64, error) {
	if d.paged != nil {
		return decodePagedMetricChunk(d, blk, dst, d.i64)
	}
	return decodeOneBlockInto(&d.streams, d.rows, blk, dst, d.i64)
}

// DecodeFloat64 decodes block blk into a fresh slice (for a float64 column).
func (d *Decoder) DecodeFloat64(blk int) ([]float64, error) {
	return d.DecodeFloat64Into(blk, nil)
}

// DecodeFloat64Into is the float64 analog of [Decoder.DecodeInt64Into].
func (d *Decoder) DecodeFloat64Into(blk int, dst []float64) ([]float64, error) {
	if d.paged != nil {
		return decodePagedMetricChunk(d, blk, dst, d.f64)
	}
	return decodeOneBlockInto(&d.streams, d.rows, blk, dst, d.f64)
}

// SharedEntries returns the column's shared dictionary, nil for a column without one, and the one
// token that names it for the decoder's life. The entries are read-only and shared with every column
// this decoder produces.
func (d *Decoder) SharedEntries() ([][]byte, DictGen) { return d.shared.entries, d.sharedGen.token() }

// DecodeBytes decodes the named blocks of a bytes column, in ascending order, merged into one
// [chunk.DictColumn] over their concatenated rows; a nil selection decodes the whole column.
//
// It takes a block set rather than a single block because each granule may carry its own dictionary,
// so ids only become comparable once [chunk.DictMerger] has remapped them into a shared one — the
// same reason [ColumnReader.DecodeBlocksBytes] has this shape and the int64/float64 paths do not.
func (d *Decoder) DecodeBytes(blocks []int) (*chunk.DictColumn, error) {
	if d.kind != KindBytes {
		return nil, errors.Errorf("block: column is %s, not bytes", d.kind)
	}

	d.granules.retire()

	return decodeBlockedBytes(d.streams.dir, d.streams.comp, d.rows, blocks, d.shared)
}

// decodeOneBlockInto decompresses and decodes a single block into dst (reusing dst's backing array
// when its capacity allows), taking its stream from s (whose frame buffer is retained across calls).
// A nil dst decodes into a fresh slice.
func decodeOneBlockInto[T any](
	s *blockStreams, rows, blk int, dst []T, dec decodeFunc[T],
) ([]T, error) {
	if dec == nil {
		return nil, errors.New("block: nil decoder")
	}

	if blk < 0 || blk >= s.dir.nBlocks() {
		return nil, errors.Errorf("block: block %d out of range [0,%d)", blk, s.dir.nBlocks())
	}

	stream, err := s.granule(blk)
	if err != nil {
		return nil, err
	}

	out, _, err := dec(dst[:0], stream, blockRowsAt(s.dir, rows, blk))

	return out, err
}

// rowCursor is the forward-cursor shape shared by [chunk.TsCursor] and [chunk.FloatDecoder].
type rowCursor[T any] interface {
	Len() int
	Pos() int
	Next() (T, error)
}

// blockedCursor is a forward cursor over a blocked column: it decodes one block at a time, opening
// the next block when the current is exhausted, so it spans block boundaries transparently. Each
// block is an independent codec stream (its row 0 is absolute). Crossing a boundary resets the
// per-block decoder where supported, retaining only reusable scratch.
type blockedCursor[T any, C rowCursor[T]] struct {
	streams blockStreams
	codec   chunk.Codec
	open    func(chunk.Codec, []byte) (C, error)
	rows    int
	pos     int
	blk     int  // index of the open block; -1 before the first
	opened  bool // cur holds block blk's decoder
	cur     C
}

type (
	blockedTsCursor    = blockedCursor[int64, chunk.TsCursor]
	blockedFloatCursor = blockedCursor[float64, chunk.FloatDecoder]
)

func newBlockedTsCursor(dir blockDir, comp *compress.Compressor, codec chunk.Codec, rows int) *blockedTsCursor {
	return &blockedTsCursor{streams: newBlockStreams(dir, comp), codec: codec, open: chunk.NewTsCursor, rows: rows, blk: -1}
}

func newBlockedFloatCursor(dir blockDir, comp *compress.Compressor, codec chunk.Codec, rows int) *blockedFloatCursor {
	return &blockedFloatCursor{streams: newBlockStreams(dir, comp), codec: codec, open: chunk.NewFloatDecoder, rows: rows, blk: -1}
}

func (c *blockedCursor[T, C]) Len() int { return c.rows }
func (c *blockedCursor[T, C]) Pos() int { return c.pos }

// SkipToRow advances to a granule boundary or the end without decoding skipped rows.
func (c *blockedCursor[T, C]) SkipToRow(row int) error {
	if row < c.pos || row > c.rows {
		return errors.New("block: skip outside forward cursor range")
	}
	target := c.streams.dir.nBlocks()
	if row < c.rows {
		target = c.streams.dir.blockAt(row)
		lo, _ := c.streams.dir.span(target, c.rows)
		if lo != row {
			return errors.New("block: skip requires granule boundary")
		}
	}
	c.pos, c.blk, c.opened = row, target-1, false
	return nil
}

func (c *blockedCursor[T, C]) Next() (T, error) {
	var zero T

	for !c.opened || c.cur.Pos() >= c.cur.Len() {
		c.blk++
		if c.blk >= c.streams.dir.nBlocks() {
			return zero, errCursorEOF
		}

		stream, err := c.streams.granule(c.blk)
		if err != nil {
			return zero, err
		}

		if reset, ok := any(c.cur).(interface{ Reset(src []byte) error }); ok {
			err = reset.Reset(stream)
		} else {
			c.cur, err = c.open(c.codec, stream)
		}
		if err != nil {
			c.opened = false

			return zero, errors.Wrapf(err, "block %d", c.blk)
		}

		variable := c.streams.dir.rowStarts != nil || c.streams.dir.chunks != nil
		if (c.codec == chunk.CodecFloatGroups || variable) && c.cur.Len() != blockRowsAt(c.streams.dir, c.rows, c.blk) {
			return zero, errors.New("block: grouped cursor row mismatch")
		}
		c.opened = true
	}

	v, err := c.cur.Next()
	if err != nil {
		return zero, err
	}

	c.pos++

	return v, nil
}

func floatGroupRange(dst, ends []int, lo, hi int) []int {
	start, _ := slices.BinarySearch(ends, lo+1)
	for _, end := range ends[start:] {
		if end >= hi {
			break
		}
		dst = append(dst, end-lo)
	}
	return append(dst, hi-lo)
}
