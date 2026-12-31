package engine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/signal"
)

// STA3 stores sum/min/max in SIDX order. Exact stats are written only for unsampled
// runs without duplicate timestamps, so the SIDX row span supplies the count.
const (
	statsPageMagic      uint32 = 0x53544133
	statsPageRows              = 256
	statsRowBytes              = 24
	statsPageBytes             = statsPageRows * statsRowBytes
	statsReadAheadPages        = 16
)

func statsPageCount(n int) int { return (n + statsPageRows - 1) / statsPageRows }

func statsPageSize(n int) int64 {
	return 4 + int64(n)*statsRowBytes + int64(statsPageCount(n))*4 + sidecar.OrdinalFooterBytes
}

type statsPageWriter struct {
	w         backend.ObjectWriter
	buf       []byte
	checksums []byte
	rows      int
}

func openStatsPageWriter(ctx context.Context, b backend.Backend, key string) (*statsPageWriter, error) {
	w, err := backend.CreateObjectDeferred(ctx, b, key)
	if err != nil {
		return nil, err
	}
	s := &statsPageWriter{w: w, buf: make([]byte, 0, statsPageBytes)}
	header := binary.BigEndian.AppendUint32(s.buf, statsPageMagic)
	if err := s.write(header); err != nil {
		w.Abort()
		return nil, err
	}
	return s, nil
}

func (s *statsPageWriter) Abort() { s.w.Abort() }

func (s *statsPageWriter) write(data []byte) error {
	n, err := s.w.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func (s *statsPageWriter) append(ctx context.Context, stat SeriesAgg, count int) error {
	// The spool stores the exact count, but does not serialize Rows separately.
	if stat.Count != float64(count) {
		return errStatsCorrupt
	}
	s.buf = binary.BigEndian.AppendUint64(s.buf, math.Float64bits(stat.Sum))
	s.buf = binary.BigEndian.AppendUint64(s.buf, math.Float64bits(stat.Min))
	s.buf = binary.BigEndian.AppendUint64(s.buf, math.Float64bits(stat.Max))
	s.rows++
	if len(s.buf) == statsPageBytes {
		return s.flush(ctx)
	}
	return nil
}

func (s *statsPageWriter) flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(s.buf) == 0 {
		return nil
	}
	s.checksums = binary.BigEndian.AppendUint32(s.checksums, crc32.Checksum(s.buf, statsCRC))
	if err := s.write(s.buf); err != nil {
		return err
	}
	s.buf = s.buf[:0]
	return nil
}

func (s *statsPageWriter) commit(ctx context.Context, binding [32]byte, count int) error {
	if s.rows != count {
		return errStatsCorrupt
	}
	if err := s.flush(ctx); err != nil {
		return err
	}
	if err := s.write(s.checksums); err != nil {
		return err
	}
	footer := sidecar.AppendOrdinalFooter(nil, binding, count, crc32.Checksum(s.checksums, statsCRC))
	if err := s.write(footer); err != nil {
		return err
	}
	return s.w.Commit(ctx)
}

func (p *part) statsPageDirectory(raw []byte) ([]byte, error) {
	n := p.index.seriesCount()
	size := statsPageCount(n) * 4
	if len(raw) != size+sidecar.OrdinalFooterBytes {
		return nil, errStatsCorrupt
	}
	dir := raw[:size]
	if err := sidecar.CheckOrdinalFooter(raw[size:], p.ordinalMetadataBinding(), n, crc32.Checksum(dir, statsCRC)); err != nil {
		return nil, errStatsCorrupt
	}
	return dir, nil
}

func checkStatsPage(page, dir []byte, index int) error {
	if crc32.Checksum(page, statsCRC) != binary.BigEndian.Uint32(dir[index*4:]) {
		return errStatsCorrupt
	}
	return nil
}

func statsPageEntry(row []byte, rng rowRange) SeriesAgg {
	n := rng.end - rng.start
	return SeriesAgg{
		Count: float64(n), Rows: int64(n),
		Sum: math.Float64frombits(binary.BigEndian.Uint64(row)),
		Min: math.Float64frombits(binary.BigEndian.Uint64(row[8:])),
		Max: math.Float64frombits(binary.BigEndian.Uint64(row[16:])),
	}
}

// selectedPagedStats reads one directory and only the selected pages. For dense
// selectors, adjacent pages share a bounded range request to avoid one RPC per page.
func (p *part) selectedPagedStats(ctx context.Context, ids []signal.SeriesID, raw []byte) (map[signal.SeriesID]SeriesAgg, error) {
	n := p.index.seriesCount()
	key := statsKey(p.prefix)
	if raw != nil && int64(len(raw)) != statsPageSize(n) {
		return nil, errStatsCorrupt
	}
	read := func(off, size int64) ([]byte, error) {
		if raw != nil {
			return raw[off : off+size], nil
		}
		return backend.ReadPageView(ctx, p.be, key, off, size)
	}
	start := int64(4) + int64(n)*statsRowBytes
	directory, err := read(start, statsPageSize(n)-start)
	if err != nil {
		return nil, err
	}
	dir, err := p.statsPageDirectory(directory)
	if err != nil {
		return nil, err
	}
	out := make(map[signal.SeriesID]SeriesAgg, min(n, len(ids)))
	var index sidxPositionCursor
	span := 1
	if len(ids) >= max(statsReadAheadPages, statsPageCount(n)) {
		span = statsReadAheadPages
	}
	var data []byte
	first, checked := -1, -1
	for _, id := range ids {
		pos, rng, found, err := index.positionRange(ctx, p.index, id)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if pos < 0 || pos >= n {
			return nil, errStatsCorrupt
		}
		page := pos / statsPageRows
		if first < 0 || page < first || page >= first+span {
			first = page / span * span
			lo, hi := first*statsPageRows, min(n, (first+span)*statsPageRows)
			data, err = read(4+int64(lo)*statsRowBytes, int64(hi-lo)*statsRowBytes)
			if err != nil {
				return nil, err
			}
			if len(data) != (hi-lo)*statsRowBytes {
				return nil, errStatsCorrupt
			}
		}
		if checked != page {
			lo := (page - first) * statsPageBytes
			if err := checkStatsPage(data[lo:min(lo+statsPageBytes, len(data))], dir, page); err != nil {
				return nil, err
			}
			checked = page
		}
		out[id] = statsPageEntry(data[(pos-first*statsPageRows)*statsRowBytes:], rng)
	}
	return out, nil
}

func (p *part) decodePagedStats(ctx context.Context, raw []byte) (map[signal.SeriesID]SeriesAgg, error) {
	n := p.index.seriesCount()
	if int64(len(raw)) != statsPageSize(n) || binary.BigEndian.Uint32(raw) != statsPageMagic {
		return nil, errStatsCorrupt
	}
	entries := raw[4 : 4+n*statsRowBytes]
	dir, err := p.statsPageDirectory(raw[4+n*statsRowBytes:])
	if err != nil {
		return nil, err
	}
	for i := range statsPageCount(n) {
		lo := i * statsPageBytes
		if err := checkStatsPage(entries[lo:min(lo+statsPageBytes, len(entries))], dir, i); err != nil {
			return nil, err
		}
	}
	out := make(map[signal.SeriesID]SeriesAgg, n)
	err = p.index.forEachRange(ctx, func(id signal.SeriesID, rng rowRange) {
		out[id] = statsPageEntry(entries, rng)
		entries = entries[statsRowBytes:]
	})
	return out, err
}
