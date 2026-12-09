package watermark

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/sidecar"
)

const (
	// PagedOrdinalMagic identifies ordinal watermarks with packed, independently seekable pages.
	PagedOrdinalMagic        = 0x534d4150 // SMAP.
	scaledOrdinalMagic       = 0x534d4151 // SMAQ.
	ordinalScaled            = 1 << 7
	ordinalScale             = 1_000_000 // Nanoseconds in a millisecond.
	ordinalPageRows          = 512
	ordinalPageEntry         = 8 + 8 + 1
	maxOrdinalDirectoryCache = readerWindowBytes
	// PagedWriterScratch accounts for one input page and its temporary encoded bytes.
	PagedWriterScratch = 2 * ordinalPageRows * 8
)

// OrdinalWriter writes legacy or packed watermarks in SIDX order. The paged
// layout is magic, packed deltas, directory, then the bound ordinal footer.
// Each directory entry contains a payload-relative offset, base, and width.
type OrdinalWriter struct {
	out        *sidecar.OrdinalWriter
	page       *[ordinalPageRows]int64
	directory  []byte
	used, rows int
	bytes      uint64
}

// OpenOrdinalWriter starts a manifest-bound sidecar in the requested encoding.
func OpenOrdinalWriter(ctx context.Context, b backend.Backend, key string, paged bool) (*OrdinalWriter, error) {
	magic := uint32(OrdinalMagic)
	var page *[ordinalPageRows]int64
	if paged {
		magic = scaledOrdinalMagic
		page = new([ordinalPageRows]int64)
	}
	out, err := sidecar.OpenOrdinalWriter(ctx, b, key, magic)
	if err != nil {
		return nil, err
	}
	return &OrdinalWriter{out: out, page: page}, nil
}

// Append writes an exact covered timestamp.
func (w *OrdinalWriter) Append(ctx context.Context, timestamp int64) error {
	w.rows++
	if w.page == nil {
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], uint64(timestamp))
		return w.out.Append(ctx, value[:])
	}
	w.page[w.used] = timestamp
	w.used++
	if w.used == len(w.page) {
		return w.flushPage(ctx)
	}
	return nil
}

// DirectoryBytes accounts for the packed page directory retained until commit.
func (w *OrdinalWriter) DirectoryBytes() int64 {
	if w == nil {
		return 0
	}
	return int64(cap(w.directory))
}

// Commit closes the object with its page directory, binding, count and checksum.
func (w *OrdinalWriter) Commit(ctx context.Context, binding [32]byte, count int) error {
	if w.rows != count {
		return errors.Wrap(ErrCorrupt, "ordinal write count")
	}
	if err := w.flushPage(ctx); err != nil {
		return err
	}
	for off := 0; off < len(w.directory); {
		n := min(sidecar.ScratchBytes, len(w.directory)-off)
		if err := w.out.Append(ctx, w.directory[off:off+n]); err != nil {
			return err
		}
		off += n
	}
	return w.out.Commit(ctx, binding, count)
}

// Abort discards an uncommitted object and returns writer scratch.
func (w *OrdinalWriter) Abort() { w.out.Abort() }

func pagedOrdinalEncodedBound(count int) int64 {
	return 4 + int64(count)*8 + int64(ordinalPageCount(count))*ordinalPageEntry + sidecar.OrdinalFooterBytes
}

// AppendPagedOrdinal appends manifest-bound coverage in the order of the associated SIDX.
func AppendPagedOrdinal(dst []byte, values []int64, binding [32]byte) []byte {
	start := len(dst)
	dst = slices.Grow(dst, int(pagedOrdinalEncodedBound(len(values))))
	dst = binary.BigEndian.AppendUint32(dst, scaledOrdinalMagic)
	dir := make([]byte, 0, ordinalPageCount(len(values))*ordinalPageEntry)
	for page := range slices.Chunk(values, ordinalPageRows) {
		offset := len(dst) - start - 4
		var base uint64
		var encoding byte
		dst, base, encoding = appendPackedPage(dst, page)
		dir = appendOrdinalPage(dir, uint64(offset), base, encoding)
	}
	dst = append(dst, dir...)
	dst = append(dst, binding[:]...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(len(values)))
	return binary.BigEndian.AppendUint32(dst, crc32.Checksum(dst[start:], crcTable))
}

func (w *OrdinalWriter) flushPage(ctx context.Context) error {
	if w.used == 0 {
		return nil
	}
	var scratch [ordinalPageRows * 8]byte
	packed, base, encoding := appendPackedPage(scratch[:0], w.page[:w.used])
	if len(packed) > 0 {
		if err := w.out.Append(ctx, packed); err != nil {
			return err
		}
	}
	w.directory = appendOrdinalPage(w.directory, w.bytes, base, encoding)
	w.bytes += uint64(len(packed))
	w.used = 0
	return nil
}

func appendOrdinalPage(dst []byte, offset, base uint64, encoding byte) []byte {
	dst = binary.BigEndian.AppendUint64(dst, offset)
	dst = binary.BigEndian.AppendUint64(dst, base)
	return append(dst, encoding)
}

func appendPackedPage(dst []byte, values []int64) ([]byte, uint64, byte) {
	low, high := values[0], values[0]
	for _, v := range values[1:] {
		low, high = min(low, v), max(high, v)
	}
	span := uint64(high) - uint64(low)
	width := (bits.Len64(span) + 7) / 8
	bitsOnDisk := byte(width)
	// Prefer exact millisecond deltas when they shrink the page. Fall back
	// to the existing nanosecond delta for mixed or unaligned timestamps.
	if width > 1 && span%ordinalScale == 0 {
		scaledWidth := (bits.Len64(span/ordinalScale) + 7) / 8
		if scaledWidth < width && scaledWidth <= 5 && ordinalScaleAligned(values, low) {
			width = scaledWidth
			bitsOnDisk = ordinalScaled | byte(width)
		}
	}
	switch width {
	case 0:
		return dst, uint64(low), bitsOnDisk
	case 8:
		low = 0
	}
	size := len(values) * width
	dst = slices.Grow(dst, size)
	packed := dst[len(dst) : len(dst)+size]
	var delta [8]byte
	for i, v := range values {
		value := uint64(v) - uint64(low)
		if bitsOnDisk&ordinalScaled != 0 {
			value /= ordinalScale
		}
		binary.BigEndian.PutUint64(delta[:], value)
		copy(packed[i*width:(i+1)*width], delta[8-width:])
	}
	return dst[:len(dst)+size], uint64(low), bitsOnDisk
}

func ordinalScaleAligned(values []int64, base int64) bool {
	for _, value := range values {
		if (uint64(value)-uint64(base))%ordinalScale != 0 {
			return false
		}
	}
	return true
}
