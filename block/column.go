package block

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/simd"
)

// decimalPrecisionLossless is the precision passed to the scaled-decimal codec when a
// float column opts into [chunk.CodecDecimal]: full precision (lossless).
const decimalPrecisionLossless = 64

// Column is an input column for a part: a name, a physical [Kind], and the matching
// typed slice (exactly one of Int64/Float64/Bytes per Kind). Codec and Compress are
// optional overrides; the zero values select the per-kind default codec and no block
// compression (the chunk codecs already compress well).
type Column struct {
	Name     string
	Kind     Kind
	Int64    []int64
	Float64  []float64
	Bytes    [][]byte
	Int128   []chunk.U128
	Codec    chunk.Codec
	Compress compress.Algorithm
	// BytesBlob/BytesOffsets are the blob+offsets alternative to Bytes for a KindBytes column:
	// cell i is BytesBlob[BytesOffsets[i]:BytesOffsets[i+1]], with len(BytesOffsets) == rows+1 —
	// the head-buffer byte-column layout, accepted directly so a flush encodes straight from the
	// blob without materializing a [][]byte view per row. Offsets index the whole blob and need not
	// start at 0, so a row range of a larger column is a valid input. Used only when
	// Bytes is nil; the encoded object is byte-identical to the equivalent Bytes input.
	BytesBlob    []byte
	BytesOffsets []int32
	// BytesDict/BytesIDs are the split (dictionary) alternative to Bytes for a KindBytes column:
	// cell i is BytesDict[BytesIDs[i]] — the shape a merge already holds when it reads a
	// dictionary-encoded byte column, accepted directly so the writers build their dictionaries by
	// remapping entry indices instead of re-hashing every row. Used only when Bytes is nil and
	// BytesOffsets is empty; the encoded object is byte-identical to the equivalent Bytes input.
	//
	// BytesDict must be distinct by value: the encoders deduplicate by index, so two entries holding
	// equal bytes yield two dictionary entries — a valid stream, but not the same one. Only
	// [chunk.CodecDict] accepts this form.
	BytesDict [][]byte
	BytesIDs  []int32
	// AutoCodec, when set on a float64 column with no explicit Codec, picks the smaller of the
	// lossless float codecs (Gorilla XOR vs scaled-decimal+delta) by trial-encoding — so an
	// integer-valued or low-precision column (e.g. a counter) takes the far denser decimal path
	// while a high-entropy column keeps Gorilla. Lossless either way (see [chooseFloatCodec]).
	AutoCodec bool
	// FloatGroupEnds gives increasing group ends for [chunk.CodecFloatGroups], ending at the row count.
	FloatGroupEnds []int
	// FloatPrecisionBits, when in 1..63 on an AutoCodec float column, requests *lossy* encoding:
	// the scaled-decimal codec retains only this many significant mantissa bits (fewer ⇒ denser,
	// less accurate), competing against lossless Gorilla so the result is never worse than
	// lossless. 0 (or ≥64) means lossless. The budget is recorded in the descriptor so the merge
	// engine reaches a fixed point (it never re-applies a budget it has already met). Set per age
	// tier by the merge engine so only old data trades accuracy for size.
	FloatPrecisionBits uint8
	// Block requests block-framed encoding: the column is split into blockRows-row blocks (the
	// part's granule size), each an independent codec stream, so a reader can decode one block at a
	// time (sub-part seek). Only the per-row sequential codecs (DoD/T64 int64, Gorilla/decimal
	// float64) are blockable — the metric ts/value/sf columns. The zero value keeps the prior
	// single-stream layout. See blockcolumn.go.
	Block bool
	// RawFallback keeps a framed byte column seekable when no granule can use the shared dictionary.
	// Applies to dictionary byte columns supplied as rows or a blob.
	RawFallback bool
	// Observer, when set, is told the values the writer encodes. Valid only on a block-framed
	// [KindBytes] [chunk.CodecDict] column.
	Observer BytesObserver
	// GranuleObserver sees the distinct values and row counts for each dictionary granule.
	// Both slices alias writer scratch and are valid only during the callback.
	GranuleObserver func(rows int, values [][]byte, counts []uint64)
	// RawGranuleObserver borrows the raw values and offsets of one BytesRaw stream granule.
	// The slices are valid only during the callback.
	RawGranuleObserver func(blob []byte, offsets []int32)
}

// checkObserver rejects an Observer on a column that has no dictionary granules to report.
func (c Column) checkObserver(codec chunk.Codec) error {
	if (c.Observer == nil && c.GranuleObserver == nil) || (c.Kind == KindBytes && codec == chunk.CodecDict && c.Block) {
		return nil
	}

	return errors.Errorf("block: column %q: an observer needs a block-framed %s %s column",
		c.Name, KindBytes, chunk.CodecDict)
}

func (c Column) checkStreamObserver(codec chunk.Codec) error {
	if c.RawGranuleObserver != nil && (c.Kind != KindBytes || codec != chunk.CodecBytesRaw || !c.Block) {
		return errors.Errorf("block: column %q: raw granule observer requires blocked bytesraw", c.Name)
	}
	return c.checkObserver(codec)
}

// rows returns the column's row count from the active typed slice.
func (c Column) rows() int {
	switch c.Kind {
	case KindInt64:
		return len(c.Int64)
	case KindFloat64:
		return len(c.Float64)
	case KindBytes:
		switch {
		case c.bytesBlobForm():
			return len(c.BytesOffsets) - 1
		case c.bytesSplitForm():
			return len(c.BytesIDs)
		default:
			return len(c.Bytes)
		}
	case KindInt128:
		return len(c.Int128)
	default:
		return 0
	}
}

// bytesBlobForm reports whether a KindBytes column carries its cells as BytesBlob+BytesOffsets.
func (c Column) bytesBlobForm() bool { return c.Bytes == nil && len(c.BytesOffsets) > 0 }

// bytesSplitForm reports whether a KindBytes column carries its cells as BytesDict+BytesIDs.
func (c Column) bytesSplitForm() bool {
	return c.Bytes == nil && len(c.BytesOffsets) == 0 && c.BytesIDs != nil
}

// rawBytes returns the column's *decoded* footprint: what holding its values in memory costs,
// which is what a merge's working set is made of — unlike the encoded object size, which says
// nothing about the buffers a merge holds while producing it.
func (c Column) rawBytes() int64 {
	switch c.Kind {
	case KindInt64:
		return int64(len(c.Int64)) * 8
	case KindFloat64:
		return int64(len(c.Float64)) * 8
	case KindBytes:
		if c.bytesBlobForm() {
			n := len(c.BytesOffsets)

			return int64(c.BytesOffsets[n-1] - c.BytesOffsets[0])
		}

		var n int64

		// The split form's footprint is the *expanded* one, summed over the rows: this feeds the
		// manifest's RawBytes, which sizes parts for merge tiering. Charging the id array instead
		// would report a deduplicated column as a fraction of its decoded size and let the tiering
		// select far too many parts into one merge.
		if c.bytesSplitForm() {
			for _, id := range c.BytesIDs {
				n += int64(len(c.BytesDict[id]))
			}

			return n
		}

		for _, v := range c.Bytes {
			n += int64(len(v))
		}

		return n
	case KindInt128:
		return int64(len(c.Int128)) * 16
	default:
		return 0
	}
}

// rawBytes totals the decoded footprint of a part's columns.
func rawBytes(cols []Column) int64 {
	var n int64
	for i := range cols {
		n += cols[i].rawBytes()
	}

	return n
}

// defaultCodec is the codec used when [Column.Codec] is unset (CodecNone). The
// timestamp/sort column overrides this to [chunk.CodecDoD] or [chunk.CodecDoDScaled] via the part writer.
func defaultCodec(k Kind) chunk.Codec {
	switch k {
	case KindInt64:
		return chunk.CodecT64
	case KindFloat64:
		return chunk.CodecGorilla
	case KindInt128:
		return chunk.CodecID128
	default:
		return chunk.CodecDict
	}
}

// columnLayout is how a writer lays out one column: its granule and frame sizes, the byte cap on a
// shared dictionary, and whether the descriptor records [ColumnSizing].
type columnLayout struct {
	blockRows, compressBytes int
	dictCap                  int64
	sizing                   bool
}

// buildColumn is [buildColumnWith] at the default dictionary cap and without sizing.
func buildColumn(c Column, comp *compress.Compressor, blockRows, compressBytes int) (ColumnDesc, []byte, error) {
	return buildColumnWith(c, comp, columnLayout{
		blockRows: blockRows, compressBytes: compressBytes, dictCap: defaultSharedDictBytes,
	})
}

// buildColumnWith computes a column's descriptor and serialized object. A constant column
// collapses to its descriptor with no object (the value lives in the manifest); every
// other column is a chunk-codec stream wrapped in comp's block frame. comp selects the
// block-compression algorithm recorded in the descriptor.
func buildColumnWith(c Column, comp *compress.Compressor, l columnLayout) (ColumnDesc, []byte, error) {
	if c.RawGranuleObserver != nil {
		return ColumnDesc{}, nil, errors.New("block: raw granule observer requires StreamWriter")
	}
	if !c.Kind.valid() {
		return ColumnDesc{}, nil, errors.Errorf("block: column %q has invalid kind %d", c.Name, c.Kind)
	}

	if (c.Codec == chunk.CodecFloatGroups || c.Codec == chunk.CodecAdaptiveTimestamps) && l.blockRows > chunk.MaxFloatGroupRows {
		return ColumnDesc{}, nil, errors.New("block: grouped granule exceeds row limit")
	}
	if err := c.checkFloatGroups(true); err != nil {
		return ColumnDesc{}, nil, err
	}

	codec := c.Codec
	if codec == chunk.CodecNone {
		codec = defaultCodec(c.Kind)
	}

	if c.Kind == KindBytes && c.bytesSplitForm() {
		if codec != chunk.CodecDict {
			return ColumnDesc{}, nil, errors.Errorf(
				"block: column %q carries BytesDict, which codec %s does not accept (only %s)",
				c.Name, codec, chunk.CodecDict)
		}

		// An empty entry table under a non-empty id stream is the shape a caller lands on when it
		// wires up the two halves from different places, and every id is then out of range. Say so
		// here, naming the column, rather than leaving it to the per-row guard further down.
		if len(c.BytesDict) == 0 && len(c.BytesIDs) > 0 {
			return ColumnDesc{}, nil, errors.Errorf(
				"block: column %q has %d BytesIDs but an empty BytesDict", c.Name, len(c.BytesIDs))
		}
	}

	desc := ColumnDesc{Name: c.Name, Kind: c.Kind, Codec: codec, Compress: comp.Algorithm(), Checked: true}
	if desc.Compress != compress.AlgorithmNone {
		desc.Level = comp.Level()
	}

	switch c.Kind {
	case KindInt64:
		fillInt64Stats(&desc, c.Int64)
	case KindFloat64:
		fillFloat64Stats(&desc, c.Float64)
	case KindBytes:
		switch {
		case c.bytesBlobForm():
			fillBytesBlobConst(&desc, c.BytesBlob, c.BytesOffsets)
		case c.bytesSplitForm():
			fillBytesDictConst(&desc, c.BytesDict, c.BytesIDs)
		default:
			fillBytesConst(&desc, c.Bytes)
		}
	case KindInt128:
		// No stats and never constant-collapsed: the RLE codec already shrinks a
		// single-id column to a handful of bytes, and id columns carry no min/max.
	}

	if desc.Const {
		return desc, nil, nil
	}

	// Adaptive float codec: when opted in and no codec was forced, pick the smaller encoding and
	// record the winner (and the lossy budget, if any) in the descriptor so the reader dispatches
	// correctly and the merge engine can reach its precision fixed point.
	budget := uint8(0)
	if c.AutoCodec && c.Kind == KindFloat64 && c.Codec == chunk.CodecNone {
		budget = c.FloatPrecisionBits
		if budget >= 64 {
			budget = 0 // ≥64 bits is lossless; normalize to the lossless sentinel
		}

		var stream []byte
		codec, stream = chooseFloatCodec(c.Float64, comp, budget)
		desc.Codec = codec
		desc.FloatPrecisionBits = budget

		if !c.Block {
			desc, obj := unframedColumn(desc, comp, stream, l.sizing)

			return desc, obj, nil
		}
	}

	if c.Block {
		return buildFramedColumn(c, desc, codec, budget, comp, l)
	}

	stream, err := encodeStream(c, codec)
	if err != nil {
		return ColumnDesc{}, nil, err
	}

	desc, obj := unframedColumn(desc, comp, stream, l.sizing)

	return desc, obj, nil
}

func unframedColumn(desc ColumnDesc, comp *compress.Compressor, stream []byte, sizing bool) (ColumnDesc, []byte) {
	if sizing {
		desc.HasSizing, desc.Sizing = true, ColumnSizing{StreamRaw: int64(len(stream))}
	}

	return desc, sealStream(comp, stream)
}

// objectCRCBytes is the fixed little-endian CRC32C closing an unblocked column object. A column
// written as one compressed stream has no directory to hang a per-frame checksum off and is only
// ever read whole, so the checksum covers the object and sits at its end.
const objectCRCBytes = 4

// sealStream compresses a column's codec stream into its object and closes it with the checksum the
// read path verifies ([ColumnDesc.Checked]).
func sealStream(comp *compress.Compressor, stream []byte) []byte {
	obj := comp.Compress(nil, stream)

	return binary.LittleEndian.AppendUint32(obj, crc32.Checksum(obj, castagnoli))
}

// verifyStream strips and checks an unblocked column object's trailing checksum, returning the
// compressed bytes it covers. A column from a part written before the checksums existed carries
// none and is returned as-is.
func verifyStream(object []byte, desc ColumnDesc) ([]byte, error) {
	if !desc.Checked {
		return object, nil
	}

	if len(object) < objectCRCBytes {
		return nil, errors.Wrapf(ErrCorrupt, "column %q: object too short for its checksum", desc.Name)
	}

	body := object[:len(object)-objectCRCBytes]

	want := binary.LittleEndian.Uint32(object[len(object)-objectCRCBytes:])
	if got := crc32.Checksum(body, castagnoli); got != want {
		return nil, errors.Wrapf(ErrCorrupt, "column %q: checksum %08x, want %08x", desc.Name, got, want)
	}

	return body, nil
}

// chooseFloatCodec picks the denser float encoding for vals, returning the winning codec and its
// encoded (pre-block-compression) stream. Gorilla XOR is always lossless and is the floor.
//
// budget == 0 selects the lossless regime: the scaled-decimal codec is taken only when it is
// strictly smaller after block compression AND a verification decode reproduces vals (so an
// integer/low-precision column compresses far better, never risking precision).
//
// budget in 1..63 selects the lossy regime requested by an age tier: the scaled-decimal codec
// retains only budget significant bits, trading accuracy for size. It is offered only for all-
// finite columns (it cannot represent NaN/±Inf) and chosen only when actually smaller than
// Gorilla — so even in a lossy tier a column that compresses better losslessly stays lossless.
// Sizes are compared post-compression via comp so the choice reflects the bytes actually written.
func chooseFloatCodec(vals []float64, comp *compress.Compressor, budget uint8) (chunk.Codec, []byte) {
	gorilla := chunk.EncodeFloats(nil, vals)
	bestStream, bestCodec := gorilla, chunk.CodecGorilla
	bestSize := len(comp.Compress(nil, gorilla))

	if budget == 0 {
		decimal := chunk.EncodeFloatsDecimal(nil, vals, decimalPrecisionLossless)
		if len(comp.Compress(nil, decimal)) < bestSize && decimalRoundTrips(decimal, vals) {
			bestStream, bestCodec = decimal, chunk.CodecDecimal
		}

		return bestCodec, bestStream
	}

	if floatsAllFinite(vals) {
		decimal := chunk.EncodeFloatsDecimal(nil, vals, budget)
		if len(comp.Compress(nil, decimal)) < bestSize {
			bestStream, bestCodec = decimal, chunk.CodecDecimal
		}
	}

	return bestCodec, bestStream
}

// floatsAllFinite reports whether vals contains no NaN or ±Inf — the precondition for the
// scaled-decimal codec, which cannot represent non-finite values.
func floatsAllFinite(vals []float64) bool {
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}

	return true
}

// decimalRoundTrips reports whether the scaled-decimal stream decodes back to vals with no loss
// of metric value. It is the lossless guard for the adaptive choice: a column the decimal codec
// cannot represent is left on Gorilla. The comparison is IEEE numeric equality, which rejects
// any real precision loss and (because NaN ≠ NaN) any NaN, while tolerating the single harmless
// divergence the codec can introduce — negative zero decoding to positive zero. −0 and +0 are
// numerically identical and indistinguishable to every metric query, so collapsing a spurious −0
// (typically a rounding artifact) to +0 is value-preserving and lets a whole column take the far
// denser decimal path instead of being poisoned by one −0.
func decimalRoundTrips(stream []byte, vals []float64) bool {
	got, _, err := chunk.DecodeFloatsDecimal(nil, stream)
	if err != nil || len(got) != len(vals) {
		return false
	}

	for i := range vals {
		if got[i] != vals[i] {
			return false
		}
	}

	return true
}

func encodeStream(c Column, codec chunk.Codec) ([]byte, error) {
	switch {
	case c.Kind == KindInt64 && codec == chunk.CodecDoD:
		return chunk.EncodeTimestamps(nil, c.Int64), nil
	case c.Kind == KindInt64 && codec == chunk.CodecDoDScaled:
		return chunk.EncodeTimestampsScaled(nil, c.Int64), nil
	case c.Kind == KindInt64 && codec == chunk.CodecAdaptiveTimestamps:
		return chunk.EncodeTimestampsAdaptive(nil, c.Int64)
	case c.Kind == KindInt64 && codec == chunk.CodecT64:
		return chunk.EncodeIntsT64(nil, c.Int64), nil
	case c.Kind == KindFloat64 && codec == chunk.CodecGorilla:
		return chunk.EncodeFloats(nil, c.Float64), nil
	case c.Kind == KindFloat64 && codec == chunk.CodecDecimal:
		return chunk.EncodeFloatsDecimal(nil, c.Float64, decimalPrecisionLossless), nil
	case c.Kind == KindBytes && codec == chunk.CodecDict:
		if c.bytesBlobForm() {
			return chunk.EncodeBytesBlob(nil, c.BytesBlob, c.BytesOffsets), nil
		}

		if c.bytesSplitForm() {
			return chunk.EncodeBytesDict(nil, c.BytesDict, c.BytesIDs), nil
		}

		return chunk.EncodeBytes(nil, c.Bytes), nil
	case c.Kind == KindBytes && codec == chunk.CodecBytesRaw:
		if c.bytesBlobForm() {
			return chunk.EncodeBytesRawBlob(nil, c.BytesBlob, c.BytesOffsets), nil
		}

		return chunk.EncodeBytesRaw(nil, c.Bytes), nil
	case c.Kind == KindInt128 && codec == chunk.CodecID128:
		return chunk.EncodeU128(nil, c.Int128), nil
	default:
		return nil, errors.Errorf("block: codec %s invalid for kind %s", codec, c.Kind)
	}
}

func fillInt64Stats(d *ColumnDesc, vals []int64) {
	if len(vals) == 0 {
		return
	}

	lo, hi := simd.MinMaxInt64(vals)

	d.MinInt64, d.MaxInt64 = lo, hi
	if lo == hi {
		d.Const = true
		d.ConstInt64 = lo
	}
}

func fillFloat64Stats(d *ColumnDesc, vals []float64) {
	if len(vals) == 0 {
		return
	}

	// All-same (Const) detection: bail on the first differing bit pattern, so varied data pays O(1)
	// here. An all-constant column is its own min and max (NaN included, matching the prior
	// behavior), so it needs no min/max scan.
	firstBits := math.Float64bits(vals[0])
	allSame := true

	for _, v := range vals[1:] {
		if math.Float64bits(v) != firstBits {
			allSame = false

			break
		}
	}

	if allSame {
		d.MinFloat64, d.MaxFloat64 = vals[0], vals[0]
		d.Const = true
		d.ConstFloat64 = vals[0]

		return
	}

	// Min/max ignoring NaN, vectorized (SIMD). The (+Inf, -Inf) sentinel (min > max) means every
	// value was NaN, for which there is no meaningful range — fall back to the first value.
	lo, hi := simd.MinMaxFloat64(vals)
	if lo > hi {
		lo, hi = vals[0], vals[0]
	}

	d.MinFloat64, d.MaxFloat64 = lo, hi
}

func fillBytesConst(d *ColumnDesc, vals [][]byte) {
	if len(vals) == 0 {
		return
	}

	for _, v := range vals[1:] {
		if !bytes.Equal(v, vals[0]) {
			return
		}
	}

	d.Const = true
	d.ConstBytes = append([]byte(nil), vals[0]...)
}

// fillBytesBlobConst is [fillBytesConst] over the blob+offsets column form.
func fillBytesBlobConst(d *ColumnDesc, blob []byte, offsets []int32) {
	rows := len(offsets) - 1
	if rows < 1 {
		return
	}

	first := blob[offsets[0]:offsets[1]]
	for i := 1; i < rows; i++ {
		if !bytes.Equal(blob[offsets[i]:offsets[i+1]], first) {
			return
		}
	}

	d.Const = true
	d.ConstBytes = append([]byte(nil), first...)
}

// fillBytesDictConst is [fillBytesConst] over the split column form. Entries are distinct by value,
// so every cell being equal is exactly every id being equal — no byte comparison needed.
func fillBytesDictConst(d *ColumnDesc, entries [][]byte, ids []int32) {
	if len(ids) == 0 {
		return
	}

	for _, id := range ids[1:] {
		if id != ids[0] {
			return
		}
	}

	d.Const = true
	d.ConstBytes = append([]byte(nil), entries[ids[0]]...)
}

// ColumnReader gives lazy, decode-on-demand access to one column of a part. Constant
// columns are synthesized from the manifest with no I/O; other columns are decompressed
// and decoded only when an accessor is called (DESIGN.md §7: decode only what the query
// touches). It is created by [PartReader.Column].
type ColumnReader struct {
	desc   ColumnDesc
	object []byte // compress-framed stream; nil for a constant column
	comp   *compress.Compressor
	rows   int
	limits decodeLimits

	// Parsed shared dictionary, for a bytes column carrying one (see shareddict.go). Parsed once and
	// kept, since every granule of the column resolves its ids against the same entries. sharedRest
	// is the block-framed container after a leading dictionary.
	shared     sharedDict
	sharedRest []byte
	sharedDone bool
}

func newColumnReader(desc ColumnDesc, object []byte, comp *compress.Compressor, rows int) *ColumnReader {
	return &ColumnReader{desc: desc, object: object, comp: comp, rows: rows, limits: columnLimits(desc, 0, rows)}
}

// Kind reports the column's physical type.
func (r *ColumnReader) Kind() Kind { return r.desc.Kind }

// Len reports the column's row count.
func (r *ColumnReader) Len() int { return r.rows }

// Const returns the column's constant value (int64/float64/[]byte per Kind) and true if
// the column was constant-collapsed; otherwise (nil, false).
func (r *ColumnReader) Const() (any, bool) {
	if !r.desc.Const {
		return nil, false
	}

	switch r.desc.Kind {
	case KindInt64:
		return r.desc.ConstInt64, true
	case KindFloat64:
		return r.desc.ConstFloat64, true
	default:
		return r.desc.ConstBytes, true
	}
}

// Int64 decodes the column into dst (reusing its capacity) and returns the result.
// It errors if the column is not [KindInt64].
func (r *ColumnReader) Int64(dst []int64) ([]int64, error) {
	if r.desc.Kind != KindInt64 {
		return nil, errors.Errorf("block: column %q is %s, not int64", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Const {
		return fillConst(dst, r.rows, r.desc.ConstInt64), nil
	}

	return decodeColumn(r, dst, r.int64Decoder())
}

// Float64 decodes the column into dst (reusing its capacity) and returns the result.
// It errors if the column is not [KindFloat64].
func (r *ColumnReader) Float64(dst []float64) ([]float64, error) {
	if r.desc.Kind != KindFloat64 {
		return nil, errors.Errorf("block: column %q is %s, not float64", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Const {
		return fillConst(dst, r.rows, r.desc.ConstFloat64), nil
	}

	return decodeColumn(r, dst, r.float64Decoder())
}

// ID128 decodes the column into dst (reusing its capacity) and returns the result. It
// errors if the column is not [KindInt128]. Id columns are never constant-collapsed, so
// the value always comes from the decoded RLE stream.
func (r *ColumnReader) ID128(dst []chunk.U128) ([]chunk.U128, error) {
	if r.desc.Kind != KindInt128 {
		return nil, errors.Errorf("block: column %q is %s, not int128", r.desc.Name, r.desc.Kind)
	}

	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	out, _, err := chunk.DecodeU128(dst[:0], stream, r.rows)

	return out, err
}

// VisitID128Runs visits a stream ID column without materializing the ID of each row.
func (r *ColumnReader) VisitID128Runs(visit func(chunk.U128, int)) error {
	if r.desc.Kind != KindInt128 {
		return errors.Errorf("block: column %q is %s, not int128", r.desc.Name, r.desc.Kind)
	}
	stream, err := r.stream()
	if err != nil {
		return err
	}
	_, err = chunk.VisitU128Runs(stream, r.rows, visit)
	return err
}

// fillConst materializes a constant column: n copies of v into dst (reusing capacity).
func fillConst[T any](dst []T, n int, v T) []T {
	dst = dst[:0]
	for range n {
		dst = append(dst, v)
	}

	return dst
}

// decodeColumn runs the selected typed decoder over the column. A blocked column decodes each block
// in turn (its object is a [blockDir] + per-block streams); an unblocked column decompresses its
// single stream and decodes it. A nil decoder means the descriptor's codec does not match the
// column's kind.
func decodeColumn[T any](r *ColumnReader, dst []T, dec decodeFunc[T]) ([]T, error) {
	if dec == nil {
		return nil, errors.Errorf("block: codec %s invalid for column %q", r.desc.Codec, r.desc.Name)
	}

	if r.desc.Blocked {
		dir, err := r.blockDir()
		if err != nil {
			return nil, errors.Wrapf(err, "column %q", r.desc.Name)
		}

		return decodeBlockedColumn(dir, r.comp, r.rows, dst, dec)
	}

	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	out, _, err := dec(dst[:0], stream, r.rows)

	return out, err
}

// RangeInt64 decodes only rows [lo,hi) of an int64 column into a buffer reusing dst's capacity. For a
// blocked column it decodes just the blocks spanning the range (sub-part seek); for an unblocked one
// it decodes the whole column and slices, so callers get a uniform seek API regardless of layout.
// Requires 0 ≤ lo < hi ≤ Len().
func (r *ColumnReader) RangeInt64(dst []int64, lo, hi int) ([]int64, error) {
	if r.desc.Kind != KindInt64 {
		return nil, errors.Errorf("block: column %q is %s, not int64", r.desc.Name, r.desc.Kind)
	}

	return decodeRange(r, dst, lo, hi, r.desc.ConstInt64, r.int64Decoder())
}

// RangeFloat64 decodes only rows [lo,hi) of a float64 column. See [ColumnReader.RangeInt64].
func (r *ColumnReader) RangeFloat64(dst []float64, lo, hi int) ([]float64, error) {
	if r.desc.Kind != KindFloat64 {
		return nil, errors.Errorf("block: column %q is %s, not float64", r.desc.Name, r.desc.Kind)
	}

	return decodeRange(r, dst, lo, hi, r.desc.ConstFloat64, r.float64Decoder())
}

// decodeRange returns rows [lo,hi) of a column. A constant column repeats its value; a blocked column
// decodes only the spanning blocks; an unblocked column decodes fully and slices.
func decodeRange[T any](r *ColumnReader, dst []T, lo, hi int, constVal T, dec decodeFunc[T]) ([]T, error) {
	if lo < 0 || hi <= lo || hi > r.rows {
		return nil, errors.Errorf("block: range [%d,%d) out of [0,%d) for column %q", lo, hi, r.rows, r.desc.Name)
	}

	if r.desc.Const {
		return fillConst(dst, hi-lo, constVal), nil
	}

	if dec == nil {
		return nil, errors.Errorf("block: codec %s invalid for column %q", r.desc.Codec, r.desc.Name)
	}

	if r.desc.Blocked {
		dir, err := r.blockDir()
		if err != nil {
			return nil, errors.Wrapf(err, "column %q", r.desc.Name)
		}

		return decodeBlockedRange(dir, r.comp, r.rows, lo, hi, dst, dec)
	}

	// Unblocked: decode the whole stream, then slice the requested rows.
	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	full, _, err := dec(dst[:0], stream, r.rows)
	if err != nil {
		return nil, err
	}

	if hi > len(full) {
		return nil, errors.Wrapf(ErrCorrupt, "range [%d,%d) past decoded rows %d", lo, hi, len(full))
	}

	return full[lo:hi], nil
}

// Bytes decodes the column into its split [chunk.DictColumn] form (unique entries + a
// per-row id array), deferring the per-row gather to [chunk.DictColumn.At]. A constant
// column is synthesized as a single-entry dictionary. It errors if the column is not
// [KindBytes].
func (r *ColumnReader) Bytes() (*chunk.DictColumn, error) {
	if r.desc.Kind != KindBytes {
		return nil, errors.Errorf("block: column %q is %s, not bytes", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Const {
		return &chunk.DictColumn{
			Entries: [][]byte{r.desc.ConstBytes},
			IDs:     make([]byte, r.rows), // all zero ⇒ every row maps to the single entry
			IDWidth: 1,
		}, nil
	}

	if r.desc.Blocked {
		dir, err := r.blockDir()
		if err != nil {
			return nil, errors.Wrapf(err, "column %q", r.desc.Name)
		}

		sd, err := r.sharedEntries()
		if err != nil {
			return nil, err
		}

		return decodeBlockedBytes(dir, r.comp, r.rows, nil, sd)
	}

	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	dc, _, err := chunk.DecodeBytesDict(stream)

	return dc, err
}

// DecodeBlocksBytes decodes only the named granules of a block-framed bytes column, merged into one
// [chunk.DictColumn] over their concatenated rows. It is the bytes counterpart of
// [ColumnReader.DecodeBlocksInt64] — the seek primitive a time-pruned query uses to read a fraction
// of a column instead of all of it.
//
// The returned column covers the selected rows *packed together*, not their positions in the part.
// Use [ColumnReader.DecodeBlocksBytesIntoColumn] when part row indices must stay valid.
func (r *ColumnReader) DecodeBlocksBytes(blocks []int) (*chunk.DictColumn, error) {
	dir, sd, err := r.blockedBytes()
	if err != nil {
		return nil, err
	}

	return decodeBlockedBytes(dir, r.comp, r.rows, blocks, sd)
}

// DecodeBlocksBytesIntoColumn decodes the named granules into a column spanning *every* row of the
// part, each granule at its own row offset.
//
// Unlike [ColumnReader.DecodeBlocksBytes], which packs the selection, this keeps part row indices
// valid — the property the int64 path gets for free by decoding into the destination at absolute
// offsets. A fetch that located its rows through the part's row-range index and its marks can then
// prune the decode without renumbering anything it already resolved.
//
// Rows outside the selected granules hold an **unspecified** value: the caller asked for these
// granules and reads only their rows. This matches [ColumnReader.DecodeBlocksInt64], where
// unselected rows keep whatever the destination held. Zeroing them would cost a pass over the rows
// the pruning exists to avoid touching.
func (r *ColumnReader) DecodeBlocksBytesIntoColumn(blocks []int) (*chunk.DictColumn, error) {
	dir, sd, err := r.blockedBytes()
	if err != nil {
		return nil, err
	}

	return decodeBlockedBytesScatter(dir, r.comp, r.rows, blocks, sd)
}

// DecodeByteRowGroups decodes the byte chunks intersecting the given sorted fixed-row
// groups. The result preserves absolute row positions throughout the column.
func (r *ColumnReader) DecodeByteRowGroups(groups []int, groupRows int) (*chunk.DictColumn, error) {
	dir, sd, err := r.blockedBytes()
	if err != nil {
		return nil, err
	}
	if groupRows <= 0 {
		return nil, errors.New("block: invalid group row size")
	}
	var blocks []int
	next := 0
	for _, group := range groups {
		if group < 0 || r.rows == 0 || group > (r.rows-1)/groupRows {
			return nil, errors.Errorf("block: row group %d outside column", group)
		}
		lo := group * groupRows
		hi := lo + min(groupRows, r.rows-lo)
		first, last := dir.blockAt(lo), dir.blockAt(hi-1)
		for b := max(first, next); b <= last; b++ {
			blocks = append(blocks, b)
		}
		next = max(next, last+1)
	}
	return decodeBlockedBytesScatter(dir, r.comp, r.rows, blocks, sd)
}

// BytesRaw decodes a [chunk.CodecBytesRaw]-encoded [KindBytes] column into its flat fixed-width
// form: the contiguous rows×width blob and width, with no per-row [][]byte headers built over it
// (unlike [ColumnReader.Bytes]) — the shape a stride/SIMD equality scan (e.g.
// [github.com/oteldb/storage/internal/simd.EqualFixed16]) operates on directly. It errors if the
// column is not [KindBytes], its codec is not [chunk.CodecBytesRaw], or it is block-framed (no
// blocked encoder exists yet for byte columns — see [ColumnReader.DecodeBlocksInt64] for the
// int64/float64 precedent this would follow).
func (r *ColumnReader) BytesRaw() (blob []byte, width int, err error) {
	if r.desc.Kind != KindBytes {
		return nil, 0, errors.Errorf("block: column %q is %s, not bytes", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Codec != chunk.CodecBytesRaw {
		return nil, 0, errors.Errorf("block: column %q codec %s is not %s", r.desc.Name, r.desc.Codec, chunk.CodecBytesRaw)
	}

	if r.desc.Const {
		width = len(r.desc.ConstBytes)
		blob = make([]byte, width*r.rows)
		for i := range r.rows {
			copy(blob[i*width:(i+1)*width], r.desc.ConstBytes)
		}

		return blob, width, nil
	}

	if r.desc.Blocked {
		return nil, 0, errors.Errorf("block: column %q is block-framed; BytesRaw does not support blocked bytes columns yet", r.desc.Name)
	}

	stream, err := r.stream()
	if err != nil {
		return nil, 0, err
	}

	blob, width, rows, err := chunk.DecodeBytesRawBlob(stream)
	if err != nil {
		return nil, 0, err
	}

	if rows != r.rows {
		return nil, 0, errors.Wrapf(ErrCorrupt, "column %q decoded %d rows, want %d", r.desc.Name, rows, r.rows)
	}

	return blob, width, nil
}

// TsCursor returns a forward cursor over a [KindInt64] timestamp column (delta-of-delta). A
// constant-collapsed column yields a repeating cursor. It is the streaming-merge form of Int64:
// same decode, but one row at a time so a merge holds only one series range resident per part.
func (r *ColumnReader) TsCursor() (chunk.TsCursor, error) {
	if r.desc.Kind != KindInt64 {
		return nil, errors.Errorf("block: column %q is %s, not int64", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Const {
		return chunk.NewConstTsCursor(r.rows, r.desc.ConstInt64), nil
	}

	if r.desc.Codec != chunk.CodecDoD && r.desc.Codec != chunk.CodecDoDScaled && r.desc.Codec != chunk.CodecAdaptiveTimestamps {
		return nil, errors.Errorf("block: codec %s not a streamable timestamp codec for %q", r.desc.Codec, r.desc.Name)
	}

	if r.desc.Blocked {
		dir, err := r.blockDir()
		if err != nil {
			return nil, errors.Wrapf(err, "column %q", r.desc.Name)
		}

		return newBlockedTsCursor(dir, r.comp, r.desc.Codec, r.rows), nil
	}

	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	return chunk.NewTsCursor(r.desc.Codec, stream)
}

// FloatCursor returns a forward cursor over a [KindFloat64] column (Gorilla or scaled-decimal). A
// constant-collapsed column yields a repeating cursor. It is the streaming-merge form of Float64.
func (r *ColumnReader) FloatCursor() (chunk.FloatDecoder, error) {
	if r.desc.Kind != KindFloat64 {
		return nil, errors.Errorf("block: column %q is %s, not float64", r.desc.Name, r.desc.Kind)
	}

	if r.desc.Const {
		return chunk.NewConstFloatDecoder(r.rows, r.desc.ConstFloat64), nil
	}

	if r.desc.Blocked {
		dir, err := r.blockDir()
		if err != nil {
			return nil, errors.Wrapf(err, "column %q", r.desc.Name)
		}

		return newBlockedFloatCursor(dir, r.comp, r.desc.Codec, r.rows), nil
	}

	stream, err := r.stream()
	if err != nil {
		return nil, err
	}

	return chunk.NewFloatDecoder(r.desc.Codec, stream)
}

// Blocked reports whether the column is block-framed (and so supports DecodeBlocks*/BlockRows).
func (r *ColumnReader) Blocked() bool { return r.desc.Blocked }

// BlockRows returns the column's block size in rows, or 0 for an unblocked column.
func (r *ColumnReader) BlockRows() (int, error) {
	if !r.desc.Blocked {
		return 0, nil
	}

	dir, err := r.blockDir()
	if err != nil {
		return 0, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	return dir.blockRows, nil
}

// DecodeBlocksInt64 decodes only the given block indices of a blocked column into dst (reused), and
// returns a full-length (Len()) slice with those blocks' row spans populated — the rest of dst is
// left as-is (a caller reads only the rows it selected, which fall in the requested blocks). An
// unblocked/const column has no blocks to skip, so it decodes whole. blocks must be in range.
func (r *ColumnReader) DecodeBlocksInt64(dst []int64, blocks []int) ([]int64, error) {
	if !r.desc.Blocked {
		return r.Int64(dst)
	}

	dir, err := r.blockDir()
	if err != nil {
		return nil, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	out := growLen(dst, r.rows)

	return out, decodeBlocksInto(dir, r.comp, r.rows, out, blocks, r.int64Decoder())
}

// BlockDecoder returns a per-block decoder over a blocked column (parsing the directory once), for a
// caller that decodes individual blocks. It errors on an unblocked column.
func (r *ColumnReader) BlockDecoder() (*Decoder, error) {
	if !r.desc.Blocked {
		return nil, errors.Errorf("block: column %q is not blocked", r.desc.Name)
	}

	dir, err := r.blockDir()
	if err != nil {
		return nil, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	sd, err := r.sharedEntries()
	if err != nil {
		return nil, err
	}

	return &Decoder{
		rows:     r.rows,
		kind:     r.desc.Kind,
		codec:    r.desc.Codec,
		i64:      r.int64Decoder(),
		f64:      r.float64Decoder(),
		shared:   sd,
		granules: dictOwner{framed: true},
		streams:  newBlockStreams(dir, r.comp),
	}, nil
}

// DecodeBlocksFloat64 is the float64 analog of [ColumnReader.DecodeBlocksInt64].
func (r *ColumnReader) DecodeBlocksFloat64(dst []float64, blocks []int) ([]float64, error) {
	if !r.desc.Blocked {
		return r.Float64(dst)
	}

	dir, err := r.blockDir()
	if err != nil {
		return nil, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	out := growLen(dst, r.rows)

	return out, decodeBlocksInto(dir, r.comp, r.rows, out, blocks, r.float64Decoder())
}

// growLen returns a slice of length n reusing dst's backing array when its capacity allows.
func growLen[T any](dst []T, n int) []T {
	if cap(dst) < n {
		return make([]T, n)
	}

	return dst[:n]
}

// blockedBytes resolves the directory and shared dictionary of a block-framed bytes column, the
// setup both granule-decode entry points need.
func (r *ColumnReader) blockedBytes() (blockDir, sharedDict, error) {
	if r.desc.Kind != KindBytes {
		return blockDir{}, sharedDict{}, errors.Errorf("block: column %q is %s, not bytes", r.desc.Name, r.desc.Kind)
	}

	if !r.desc.Blocked {
		return blockDir{}, sharedDict{}, errors.Errorf("block: column %q is not block-framed", r.desc.Name)
	}

	dir, err := r.blockDir()
	if err != nil {
		return blockDir{}, sharedDict{}, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	sd, err := r.sharedEntries()
	if err != nil {
		return blockDir{}, sharedDict{}, err
	}

	return dir, sd, nil
}

// int64Decoder returns the per-block typed decoder for this column's codec, or nil for a codec that
// is not an int64 codec (the caller reports the mismatch).
func (r *ColumnReader) int64Decoder() decodeFunc[int64] {
	switch r.desc.Codec {
	case chunk.CodecDoD:
		return rowsUnchecked(chunk.DecodeTimestamps)
	case chunk.CodecDoDScaled:
		return rowsUnchecked(chunk.DecodeTimestampsScaled)
	case chunk.CodecAdaptiveTimestamps:
		return chunk.DecodeTimestampsAdaptiveRows
	case chunk.CodecT64:
		return chunk.DecodeIntsT64
	default:
		return nil
	}
}

// float64Decoder returns the per-block typed decoder for this column's codec, or nil for a codec that
// is not a float64 codec (the caller reports the mismatch).
func (r *ColumnReader) float64Decoder() decodeFunc[float64] {
	switch r.desc.Codec {
	case chunk.CodecGorilla:
		return rowsUnchecked(chunk.DecodeFloats)
	case chunk.CodecDecimal:
		return rowsUnchecked(chunk.DecodeFloatsDecimal)
	case chunk.CodecFloatGroups:
		return chunk.DecodeFloatGroupsRows
	default:
		return nil
	}
}

// blockDir parses the column's block directory, selecting the layout the descriptor records.
func (r *ColumnReader) blockDir() (blockDir, error) {
	object := r.object

	if r.desc.SharedDict && !r.desc.TrailerDict {
		if _, err := r.sharedEntries(); err != nil {
			return blockDir{}, err
		}

		object = r.sharedRest
	}

	return parseBlockDirUsing(object, r.desc, r.limits, r.comp)
}

// sharedEntries returns the column's shared dictionary, parsed once. A leading dictionary's
// block-framed remainder is kept too, since the directory sits after it in the same object.
func (r *ColumnReader) sharedEntries() (sharedDict, error) {
	if !r.desc.SharedDict || r.sharedDone {
		return r.shared, nil
	}

	var (
		sd  sharedDict
		err error
	)

	if r.desc.TrailerDict {
		if r.desc.DictOff+r.desc.DictLen > int64(len(r.object)) {
			return sharedDict{}, errors.Wrapf(ErrCorrupt, "column %q: trailer dictionary past object %d",
				r.desc.Name, len(r.object))
		}

		sd, err = parseTrailerDict(r.object[r.desc.DictOff:r.desc.DictOff+r.desc.DictLen], r.comp, r.desc)
	} else {
		sd = sharedDict{on: true}
		sd.entries, r.sharedRest, err = parseSharedDict(r.object, r.comp, r.desc.Checked, dictLimit{limit: r.limits.dict})
	}

	if err != nil {
		return sharedDict{}, errors.Wrapf(err, "column %q", r.desc.Name)
	}

	r.shared, r.sharedDone = sd, true

	return sd, nil
}

// stream decompresses the column's block frame into its raw codec stream.
func (r *ColumnReader) stream() ([]byte, error) {
	body, err := verifyStream(r.object, r.desc)
	if err != nil {
		return nil, err
	}

	out, err := decompressKept(r.comp, nil, body, r.limits.stream, r.limits.exact)
	if err != nil {
		return nil, errors.Wrapf(err, "decompress column %q", r.desc.Name)
	}

	return out, nil
}

// buildFramedColumn encodes a column that asked for block framing, granting it only where it pays.
//
// A dictionary bytes column tries the shared dictionary first: per-granule dictionaries lose every
// repeat that crosses a granule boundary, which is most of them for a column of repeating blobs. It
// declines when no granule repeats enough to benefit — which is the same thing as saying the values
// are near-unique, and framing a near-unique bytes column is a net loss. Measured on a 200k-row
// column, a *whole*-column decode of the framed form costs ~2.5x the time and ~2.9x the allocations
// of the single-stream form (8.63ms / 26.1MB against 3.40ms / 9.08MB), because every granule carries
// and rebuilds its own dictionary. A pruned read would have to skip most of the column just to break
// even, and the queries that reach these columns — a trace id, a span attribute — are exactly the
// ones with no time window to prune by.
//
// So such a column is written as a single stream instead. A part then mixes framed and unframed
// columns, which the reader has always handled: that is how a part written before framing reads.
func buildFramedColumn(
	c Column, desc ColumnDesc, codec chunk.Codec, budget uint8, comp *compress.Compressor, l columnLayout,
) (ColumnDesc, []byte, error) {
	// [CodecBytesRaw] has no dictionary to decline and is cheap to frame, so it always frames.
	if c.Kind == KindBytes && codec == chunk.CodecDict {
		return buildDictColumn(c, desc, comp, l)
	}

	desc.Blocked, desc.Framed = true, true

	acc, err := accumulateColumn(c, codec, budget, comp, l.blockRows, l.compressBytes)
	if err != nil {
		return ColumnDesc{}, nil, err
	}

	obj := acc.finishBuffered(l.blockRows, nil)

	if l.sizing {
		desc.HasSizing, desc.Sizing = true, acc.sizing()
	}

	return desc, obj, nil
}

// buildDictColumn writes a dictionary bytes column under the trailer-dictionary layout, or as one
// unframed stream when no granule joins the dictionary.
func buildDictColumn(c Column, desc ColumnDesc, comp *compress.Compressor, l columnLayout) (ColumnDesc, []byte, error) {
	if c.Observer != nil && l.blockRows <= 0 {
		return ColumnDesc{}, nil, errors.Errorf("block: column %q: an observed column needs a positive granule size", c.Name)
	}

	obj, dict, sizing, ok, err := encodeTrailerDictBytes(c, comp, l, false)
	if err != nil {
		return ColumnDesc{}, nil, err
	}

	if !ok {
		if c.Observer != nil {
			c.Observer.Dictionary(nil, nil)
		}
		if c.RawFallback && !c.bytesSplitForm() {
			desc.Codec = chunk.CodecBytesRaw
			return buildFramedColumn(c, desc, desc.Codec, 0, comp, l)
		}

		stream, err := encodeStream(c, chunk.CodecDict)
		if err != nil {
			return ColumnDesc{}, nil, err
		}

		desc, obj = unframedColumn(desc, comp, stream, l.sizing)

		return desc, obj, nil
	}

	dict.apply(&desc)

	if l.sizing {
		desc.HasSizing, desc.Sizing = true, sizing
	}

	return desc, obj, nil
}
