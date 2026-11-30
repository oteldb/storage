package watermark

import (
	"context"
	"encoding/binary"
	"math/bits"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/sidecar"
)

const (
	// PagedOrdinalMagic identifies ordinal watermarks with packed, independently seekable pages.
	PagedOrdinalMagic        = 0x534d4150 // SMAP.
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
		magic = PagedOrdinalMagic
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

func (w *OrdinalWriter) flushPage(ctx context.Context) error {
	if w.used == 0 {
		return nil
	}
	values := w.page[:w.used]
	low, high := values[0], values[0]
	for _, v := range values[1:] {
		low, high = min(low, v), max(high, v)
	}
	width := (bits.Len64(uint64(high)-uint64(low)) + 7) / 8
	if width == 8 {
		low = 0
	}
	if width != 0 {
		var packed [ordinalPageRows * 8]byte
		var delta [8]byte
		for i, v := range values {
			binary.BigEndian.PutUint64(delta[:], uint64(v)-uint64(low))
			copy(packed[i*width:(i+1)*width], delta[8-width:])
		}
		if err := w.out.Append(ctx, packed[:w.used*width]); err != nil {
			return err
		}
	}
	w.directory = binary.BigEndian.AppendUint64(w.directory, w.bytes)
	w.directory = binary.BigEndian.AppendUint64(w.directory, uint64(low))
	w.directory = append(w.directory, byte(width))
	w.bytes += uint64(w.used * width)
	w.used = 0
	return nil
}
