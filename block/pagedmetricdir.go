package block

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"sort"

	"github.com/go-faster/errors"
)

const (
	metricPageChunks = 256
	metricPageSlot   = 24
)

func metricPages(chunks int64) int64 {
	return (chunks + metricPageChunks - 1) / metricPageChunks
}

func metricTableBytes(chunks int64) int64 {
	return metricPages(chunks)*metricPageSlot + dirCRCBytes
}

type metricDirectoryWriter struct {
	table, packed, raw []byte
	row, frame, dir    int64
}

func (w *metricDirectoryWriter) page(a *blockAccum, blockRows int, emit func([]byte) error) error {
	w.table = binary.LittleEndian.AppendUint64(w.table, uint64(w.row))
	w.table = binary.LittleEndian.AppendUint64(w.table, uint64(w.frame))
	w.table = binary.LittleEndian.AppendUint64(w.table, uint64(w.dir))
	w.raw = a.appendRawDir(w.raw[:0], blockRows)
	w.packed = packCompactDir(w.packed, w.raw, a.dirComp)
	if err := emit(w.packed); err != nil {
		return err
	}
	w.dir += int64(len(w.packed))
	w.frame += int64(a.bytes)
	for _, rows := range a.chunkRows {
		w.row += int64(rows)
	}
	return nil
}

func (w *metricDirectoryWriter) footer(emit func([]byte) error) (int, error) {
	table := appendDirCRC(w.table)
	n := w.dir + int64(len(table))
	if n > math.MaxUint32 || n > int64(math.MaxInt) {
		return 0, errors.New("block: paged metric directory exceeds footer size")
	}
	table = binary.LittleEndian.AppendUint32(table, uint32(n))
	return int(n), emit(table)
}

func appendDirCRC(raw []byte) []byte {
	return binary.LittleEndian.AppendUint32(raw, crc32.Checksum(raw, castagnoli))
}

func (a *blockAccum) usePagedDirectory(blockRows int, region []byte) bool {
	if !a.pagedNumeric || !a.compactDir || region != nil || a.frameCount <= metricPageChunks ||
		a.frameCount != len(a.chunkRows) || a.frameCount != len(a.gLens) {
		return false
	}
	// The footer's 32-bit length counts the pages, table, and compact headers.
	chunks := int64(a.frameCount)
	return a.rawDirectoryBytes(blockRows)+metricTableBytes(chunks)+metricPages(chunks)*64 <= min(math.MaxUint32, int64(math.MaxInt))
}

func (a *blockAccum) finishPagedDirectory(ctx context.Context, blockRows int) (int64, error) {
	w := metricDirectoryWriter{table: make([]byte, 0, metricTableBytes(int64(a.frameCount))+footerLenBytes)}
	wire := a.frameDir
	for start := 0; start < a.frameCount; start += metricPageChunks {
		end := min(start+metricPageChunks, a.frameCount)
		c := dirCursor{object: wire}
		var packed int
		for range end - start {
			// Each variable numeric chunk owns one frame. These records were built by seal.
			if _, err := c.uvarint("frame granules"); err != nil {
				return 0, err
			}
			n, err := c.uvarint("frame length")
			if err != nil {
				return 0, err
			}
			packed += int(n)
			if _, err := c.u32("frame CRC"); err != nil {
				return 0, err
			}
		}
		page := blockAccum{
			frameDir: wire[:c.pos], frameCount: end - start, bytes: packed,
			gLens: a.gLens[start:end], chunkRows: a.chunkRows[start:end],
			variable: true, timeBounds: a.timeBounds, dirComp: a.dirComp,
		}
		if page.timeBounds {
			page.minKeys, page.maxKeys = a.minKeys[start:end], a.maxKeys[start:end]
		}
		if err := w.page(&page, blockRows, a.emit); err != nil {
			return 0, err
		}
		wire = wire[c.pos:]
	}
	var err error
	a.dirLen, err = w.footer(a.emit)
	if err != nil {
		return 0, err
	}
	a.pagedDir = true
	sink := a.sink
	a.sink, a.pending, a.packed = nil, nil, nil
	return a.written, sink.Commit(ctx)
}

type metricPageTable struct {
	index                []byte
	rows, chunks         int
	frameBytes, dirBytes int64
}

func (t metricPageTable) row(i int) int {
	return int(binary.LittleEndian.Uint64(t.index[i*metricPageSlot:]))
}

func (t metricPageTable) frame(i int) int64 {
	return int64(binary.LittleEndian.Uint64(t.index[i*metricPageSlot+8:]))
}

func (t metricPageTable) dir(i int) int64 {
	return int64(binary.LittleEndian.Uint64(t.index[i*metricPageSlot+16:]))
}

func (t metricPageTable) count() int { return len(t.index) / metricPageSlot }

func (t metricPageTable) pageFor(row int) int {
	return sort.Search(t.count(), func(i int) bool { return t.row(i) > row }) - 1
}

func (t metricPageTable) end(i int) (int, int64, int64) {
	if i+1 == t.count() {
		return t.rows, t.frameBytes, t.dirBytes
	}
	return t.row(i + 1), t.frame(i + 1), t.dir(i + 1)
}

func openMetricTable(raw []byte, frameBytes int64, chk dirCheck) (metricPageTable, error) {
	if chk.sizing == nil || !chk.checked || chk.rows <= 0 {
		return metricPageTable{}, errors.Wrap(ErrCorrupt, "metric page table sizing")
	}
	sizing := chk.sizing
	size := metricTableBytes(sizing.NumGranules)
	if int64(len(raw)) != size || size < dirCRCBytes || size >= sizing.DirLen || frameBytes <= 0 {
		return metricPageTable{}, errors.Wrap(ErrCorrupt, "metric page table length")
	}
	data := raw[:len(raw)-dirCRCBytes]
	if err := verifyDirCRC(raw, len(data)); err != nil {
		return metricPageTable{}, err
	}
	t := metricPageTable{index: data, rows: chk.rows, chunks: int(sizing.NumGranules), frameBytes: frameBytes, dirBytes: sizing.DirLen - size}
	var row, frame, dir uint64
	for j := range t.count() {
		slot := data[j*metricPageSlot:]
		nextRow := binary.LittleEndian.Uint64(slot)
		nextFrame := binary.LittleEndian.Uint64(slot[8:])
		nextDir := binary.LittleEndian.Uint64(slot[16:])
		if j == 0 {
			if nextRow != 0 || nextFrame != 0 || nextDir != 0 {
				return metricPageTable{}, errors.Wrap(ErrCorrupt, "metric page table origin")
			}
		} else if nextRow <= row || nextRow >= uint64(t.rows) ||
			nextFrame <= frame || nextFrame >= uint64(frameBytes) ||
			nextDir <= dir || nextDir >= uint64(t.dirBytes) {
			return metricPageTable{}, errors.Wrap(ErrCorrupt, "metric page table order")
		}
		row, frame, dir = nextRow, nextFrame, nextDir
	}

	return t, nil
}

func (t metricPageTable) checkExtent(page int, chk dirCheck) error {
	rowEnd, frameEnd, dirEnd := t.end(page)
	n := int64(min(metricPageChunks, t.chunks-page*metricPageChunks))
	limit := compactDirBound(ColumnSizing{NumGranules: n, NumFrames: n}, chk.timeBounds)
	if rows := int64(rowEnd - t.row(page)); rows < n || rows > n*int64(chk.maxBlockRows) ||
		frameEnd-t.frame(page) > satMul(n, chk.sizing.MaxFrameBytes) ||
		dirEnd-t.dir(page) > limit+binary.MaxVarintLen64+1+dirCRCBytes {
		return errors.Wrap(ErrCorrupt, "metric directory page extent")
	}
	return nil
}

func (t metricPageTable) decode(i int, packed []byte, chk dirCheck) (blockDir, error) {
	if err := t.checkExtent(i, chk); err != nil {
		return blockDir{}, err
	}
	hi, frameHi, dirHi := t.end(i)
	if int64(len(packed)) != dirHi-t.dir(i) {
		return blockDir{}, errors.Wrap(ErrCorrupt, "short metric directory page")
	}
	n := min(metricPageChunks, t.chunks-i*metricPageChunks)
	limit := compactDirBound(ColumnSizing{NumGranules: int64(n), NumFrames: int64(n)}, chk.timeBounds)
	raw, err := unpackCompactDir(packed, limit, chk.dirComp)
	if err != nil {
		return blockDir{}, err
	}
	sizing := chk.sizing
	chk.rows, chk.pageChunks = hi-t.row(i), n
	chk.sizing, chk.pagedDir, chk.compactDir = nil, false, false
	chk.rawMax, chk.rawPerGranule = int64(n)*sizing.MaxFrameRaw, 0
	d, err := parseDetachedDir(raw, frameHi-t.frame(i), chk)
	if err != nil {
		return blockDir{}, err
	}
	for i, raw := range d.frameRaw {
		if int64(raw) > sizing.MaxFrameRaw || int64(raw) > sizing.MaxGranuleRaw ||
			d.frameOff[i+1]-d.frameOff[i] > sizing.MaxFrameBytes {
			return blockDir{}, errors.Wrap(ErrCorrupt, "metric page frame sizing")
		}
	}
	base := t.frame(i)
	for f := range d.frameOff {
		d.frameOff[f] += base
	}
	return d, nil
}

// Whole-column consumers flatten pages after validating each independently compressed directory.
func parseMetricPages(raw []byte, frameBytes int64, chk dirCheck) (blockDir, error) {
	if chk.sizing == nil || int64(len(raw)) != chk.sizing.DirLen {
		return blockDir{}, errors.Wrap(ErrCorrupt, "metric directory size")
	}
	tableBytes := metricTableBytes(chk.sizing.NumGranules)
	if tableBytes >= int64(len(raw)) {
		return blockDir{}, errors.Wrap(ErrCorrupt, "short metric directory")
	}
	t, err := openMetricTable(raw[int64(len(raw))-tableBytes:], frameBytes, chk)
	if err != nil {
		return blockDir{}, err
	}
	geometry, _, timeBase := newChunkGeometry(t.chunks, chk)
	d := blockDir{
		blockRows: chk.maxBlockRows, granules: t.chunks, chunks: geometry,
		frameOff: make([]int64, t.chunks+1), frameCRC: make([]uint32, t.chunks), frameRaw: make([]int32, t.chunks),
	}

	var maxPacked, maxRaw, rawTotal int64
	for page := range t.count() {
		rowEnd, _, dirEnd := t.end(page)
		b, err := t.decode(page, raw[t.dir(page):dirEnd], chk)
		if err != nil {
			return blockDir{}, err
		}
		at := page * metricPageChunks
		copy(d.frameOff[at:], b.frameOff)
		copy(d.frameCRC[at:], b.frameCRC)
		copy(d.frameRaw[at:], b.frameRaw)
		for j := range b.granules {
			lo, hi := b.span(j, rowEnd-t.row(page))
			geometry.putRows(at+j, int64(hi-lo), int64(t.row(page)+hi))
			if chk.timeBounds {
				minimum, maximum, _ := b.chunks.bounds(j)
				geometry.putBounds(at+j, minimum, maximum, timeBase)
			}
			maxPacked = max(maxPacked, b.frameOff[j+1]-b.frameOff[j])
			maxRaw = max(maxRaw, int64(b.frameRaw[j]))
			rawTotal += int64(b.frameRaw[j])
		}
	}
	if maxPacked != chk.sizing.MaxFrameBytes || maxRaw != chk.sizing.MaxFrameRaw ||
		maxRaw != chk.sizing.MaxGranuleRaw || rawTotal != chk.sizing.StreamRaw {
		return blockDir{}, errors.Wrap(ErrCorrupt, "metric directory totals")
	}
	return d, nil
}
