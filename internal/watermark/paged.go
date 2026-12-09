package watermark

import (
	"context"
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/sidecar"
)

type ordinalPage struct {
	offset uint64
	base   uint64
	width  int
	scaled bool
}

func readOrdinalPage(raw []byte) ordinalPage {
	flag := raw[16]
	return ordinalPage{offset: binary.BigEndian.Uint64(raw), base: binary.BigEndian.Uint64(raw[8:]),
		width: int(flag &^ ordinalScaled), scaled: flag&ordinalScaled != 0}
}

func ordinalPageCount(count int) int {
	return count/ordinalPageRows + (count%ordinalPageRows+ordinalPageRows-1)/ordinalPageRows
}

func ordinalRowsInPage(count, num int) int { return min(ordinalPageRows, count-num*ordinalPageRows) }

func ordinalDirectoryStart(size int64, count int) (int64, error) {
	end := size - 4 - sidecar.OrdinalFooterBytes
	if count < 0 || end < 0 || int64(ordinalPageCount(count)) > end/ordinalPageEntry {
		return 0, errors.Wrap(ErrCorrupt, "ordinal page directory size")
	}
	return end - int64(ordinalPageCount(count))*ordinalPageEntry, nil
}

func validateDirectory(raw []byte, count, first int, offset, limit uint64, scaled bool) (uint64, error) {
	for i := 0; i < len(raw); i += ordinalPageEntry {
		p := readOrdinalPage(raw[i : i+ordinalPageEntry])
		n := uint64(ordinalRowsInPage(count, first+i/ordinalPageEntry) * p.width)
		if !p.valid(scaled) || p.offset != offset || n > limit-offset {
			return 0, errors.Wrap(ErrCorrupt, "invalid ordinal page")
		}
		offset += n
	}
	return offset, nil
}

func openPagedOrdinal(
	ctx context.Context, b backend.Backend, key string, count int, size int64, binding [32]byte, header []byte,
) (*Reader, error) {
	start, err := ordinalDirectoryStart(size, count)
	if err != nil {
		return nil, err
	}
	if err := verifyOrdinal(ctx, b, key, count, size, binding, header); err != nil {
		return nil, err
	}
	r := &Reader{
		be: b, key: key, count: count, offset: start + 4,
		ordinal: true, paged: true, scaled: binary.BigEndian.Uint32(header) == scaledOrdinalMagic,
	}
	end := size - sidecar.OrdinalFooterBytes
	var scratch []byte
	var offset uint64
	const pagesPerRead = maxOrdinalDirectoryCache / ordinalPageEntry
	for off := r.offset; off < end; {
		n := min(int64(pagesPerRead*ordinalPageEntry), end-off)
		scratch, err = backend.ReadAtAppend(ctx, b, scratch[:0], key, off, n)
		if err != nil {
			return nil, err
		}
		if int64(len(scratch)) != n {
			return nil, errors.Wrap(ErrCorrupt, "short ordinal directory")
		}
		offset, err = validateDirectory(scratch, count, int((off-r.offset)/ordinalPageEntry), offset, uint64(start), r.scaled)
		if err != nil {
			return nil, err
		}
		if r.offset == off && off+n == end {
			r.directory = scratch
		}
		off += n
	}
	if offset != uint64(start) {
		return nil, errors.Wrap(ErrCorrupt, "ordinal payload length")
	}
	return r, nil
}

func (r *Reader) packedPage(ctx context.Context, block int) (ordinalPage, error) {
	var raw []byte
	if r.directory != nil {
		off := block * ordinalPageEntry
		raw = r.directory[off : off+ordinalPageEntry]
	} else {
		var scratch [ordinalPageEntry]byte
		var err error
		raw, err = backend.ReadAtAppend(ctx, r.be, scratch[:0], r.key, r.offset+int64(block)*ordinalPageEntry, ordinalPageEntry)
		if err != nil {
			return ordinalPage{}, err
		}
		if len(raw) != ordinalPageEntry {
			return ordinalPage{}, errors.Wrap(ErrCorrupt, "short ordinal page entry")
		}
	}
	page := readOrdinalPage(raw)
	limit := uint64(r.offset - 4)
	size := uint64(ordinalRowsInPage(r.count, block) * page.width)
	if !page.valid(r.scaled) || page.offset > limit || size > limit-page.offset {
		return ordinalPage{}, errors.Wrap(ErrCorrupt, "ordinal payload bounds")
	}
	return page, nil
}

func (r *Reader) lookupPackedOrdinal(ctx context.Context, pos int) (int64, error) {
	block, index := pos/ordinalPageRows, pos%ordinalPageRows
	page, err := r.packedPage(ctx, block)
	if err != nil {
		return 0, err
	}
	if page.width == 0 {
		return int64(page.base), nil
	}
	var scratch [8]byte
	buf, err := backend.ReadAtAppend(ctx, r.be, scratch[:0], r.key, 4+int64(page.offset)+int64(index*page.width), int64(page.width))
	if err != nil {
		return 0, err
	}
	if len(buf) != page.width {
		return 0, errors.Wrap(ErrCorrupt, "short ordinal value")
	}
	return page.unpack(buf), nil
}

func (p ordinalPage) valid(scaled bool) bool {
	if p.scaled {
		return scaled && p.width > 0 && p.width <= 5
	}
	return p.width <= 8
}

func (p ordinalPage) unpack(raw []byte) int64 {
	var delta uint64
	for _, b := range raw {
		delta = delta<<8 | uint64(b)
	}
	if p.scaled {
		delta *= ordinalScale
	}
	return int64(p.base + delta)
}

// IsOrdinal identifies the legacy or packed coverage encodings bound to a part.
func IsOrdinal(raw []byte) bool {
	if len(raw) < 4 {
		return false
	}
	magic := binary.BigEndian.Uint32(raw)
	return magic == OrdinalMagic || magic == PagedOrdinalMagic || magic == scaledOrdinalMagic
}

// VisitOrdinal validates a complete sidecar and visits timestamps in SIDX order.
func VisitOrdinal(raw []byte, binding [32]byte, count int, visit func(int64) bool) error {
	if !IsOrdinal(raw) || count < 0 {
		return errors.Wrap(ErrCorrupt, "ordinal header")
	}
	body, err := sidecar.OrdinalBody(raw, binding, count)
	if err != nil {
		return errors.Wrap(ErrCorrupt, "ordinal footer")
	}
	if binary.BigEndian.Uint32(raw) == OrdinalMagic {
		if len(body)%8 != 0 || len(body)/8 != count {
			return errors.Wrap(ErrCorrupt, "ordinal count")
		}
		for off := 0; off < len(body); off += 8 {
			if !visit(int64(binary.BigEndian.Uint64(body[off:]))) {
				break
			}
		}
		return nil
	}
	start, err := ordinalDirectoryStart(int64(len(raw)), count)
	if err != nil {
		return err
	}
	frames, dir := body[:start], body[start:]
	offset, err := validateDirectory(dir, count, 0, 0, uint64(start), binary.BigEndian.Uint32(raw) == scaledOrdinalMagic)
	if err != nil {
		return err
	}
	if offset != uint64(start) {
		return errors.Wrap(ErrCorrupt, "ordinal payload length")
	}
	for off := 0; off < len(dir); off += ordinalPageEntry {
		page := readOrdinalPage(dir[off : off+ordinalPageEntry])
		for row := range ordinalRowsInPage(count, off/ordinalPageEntry) {
			i := int(page.offset) + row*page.width
			if !visit(page.unpack(frames[i : i+page.width])) {
				return nil
			}
		}
	}
	return nil
}
