package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"sync/atomic"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

// The series-index sidecar ({prefix}/sidx) is the on-disk, binary-searchable form of a part's
// SeriesID → row-range index: the sorted distinct series ids with their run-start rows, as
// fixed-width entries so a lookup binary-searches the raw bytes in place — no per-part decode and
// no per-series Go objects. A part with a sidecar is opened without reading the series column at
// all, and its index bytes live in the (byte-bounded, evictable) backend read cache instead of
// being pinned in the heap for the part's lifetime; the engine holds a view only while a fetch is
// actually reading the part (dropped when the part's refs reach zero, see [pagedIndex]).
//
// Layout: [u32 magic "OTSI"] [u8 version=1] [uvarint numSeries] [uvarint totalRows]
// [numSeries × 20-byte entries: u64be id.Hi ‖ u64be id.Lo ‖ u32be startRow] [u32 CRC32C of all
// preceding bytes]. Entries are sorted by id; entry k's row range is
// [start(k), start(k+1)) with start(numSeries) = totalRows (runs partition the part).
//
// The sidecar is a derived structure — absent or corrupt, openPart falls back to rebuilding the
// resident index from the series column — so it carries no format-migration burden; it is still
// golden-tested against accidental byte drift.
const (
	sidxMagic            uint32 = 0x4F545349 // "OTSI"
	sidxVersion          byte   = 1
	sidxSingletonVersion byte   = 2
	sidxIDBytes                 = 16
	sidxEntryW                  = 20 // 16-byte id + 4-byte start row
)

var sidxCRC = crc32.MakeTable(crc32.Castagnoli)

// errSidxCorrupt marks an unreadable series-index sidecar; the caller falls back to the resident
// index built from the series column.
var errSidxCorrupt = errors.New("engine: corrupt series-index sidecar")

// sidxKey is the backend key of a part's series-index sidecar (deleted with the part, since
// deletePart lists and removes everything under the prefix).
func sidxKey(prefix string) string { return prefix + "/sidx" }

// encodeSeriesIndexRuns is [encodeSeriesIndex] over the series column's run-length form, for a
// streaming writer that never materializes the expanded column. Runs must be in row order with
// distinct adjacent ids and a positive count — the shape a merge emits, one run per series.
func encodeSeriesIndexRuns(runs []chunk.U128Run) []byte {
	rows := 0
	for _, r := range runs {
		rows += r.Count
	}

	buf := make([]byte, 0, 5+2*binary.MaxVarintLen64+len(runs)*sidxEntryW+4)
	buf = binary.BigEndian.AppendUint32(buf, sidxMagic)
	buf = append(buf, sidxVersion)
	buf = binary.AppendUvarint(buf, uint64(len(runs)))
	buf = binary.AppendUvarint(buf, uint64(rows))

	start := 0

	for _, r := range runs {
		buf = binary.BigEndian.AppendUint64(buf, r.Value.Hi)
		buf = binary.BigEndian.AppendUint64(buf, r.Value.Lo)
		buf = binary.BigEndian.AppendUint32(buf, uint32(start))
		start += r.Count
	}

	return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, sidxCRC))
}

// encodeSeriesIndex serializes the series-index sidecar from a part's sorted series column (each
// distinct id repeated for its contiguous run) — the same single pass as buildPartIndex, emitted
// as fixed-width entries instead of resident slices.
func encodeSeriesIndex(ids []chunk.U128) []byte {
	distinct := 0
	if len(ids) > 0 {
		distinct = 1
		for i := 1; i < len(ids); i++ {
			if ids[i] != ids[i-1] {
				distinct++
			}
		}
	}

	buf := make([]byte, 0, 5+2*binary.MaxVarintLen64+distinct*sidxEntryW+4)
	buf = binary.BigEndian.AppendUint32(buf, sidxMagic)
	buf = append(buf, sidxVersion)
	buf = binary.AppendUvarint(buf, uint64(distinct))
	buf = binary.AppendUvarint(buf, uint64(len(ids)))

	for i := 0; i < len(ids); {
		j := i + 1
		for j < len(ids) && ids[j] == ids[i] {
			j++
		}

		buf = binary.BigEndian.AppendUint64(buf, ids[i].Hi)
		buf = binary.BigEndian.AppendUint64(buf, ids[i].Lo)
		buf = binary.BigEndian.AppendUint32(buf, uint32(i))
		i = j
	}

	return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, sidxCRC))
}

// parseSeriesIndex validates a sidecar and returns its entries region (a view into data) and
// header counts. checkCRC selects full-object integrity (paid once, at part open); a reload of an
// already-validated object passes false and gets the O(1) structural checks only — every
// subsequent entry access is bounds-safe against the returned view regardless. Never panics on
// malformed input.
func parseSeriesIndex(data []byte, checkCRC bool) (entries []byte, numSeries, totalRows int, err error) {
	if len(data) < 5+2+4 { // magic+version, two ≥1-byte uvarints, crc
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "short")
	}

	body := data[:len(data)-4]
	if checkCRC && crc32.Checksum(body, sidxCRC) != binary.BigEndian.Uint32(data[len(data)-4:]) {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "crc")
	}

	if binary.BigEndian.Uint32(body) != sidxMagic {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "magic")
	}

	switch body[4] {
	case sidxVersion, sidxSingletonVersion, sidxPackedRowsVersion, sidxAssignedVersion:
	default:
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "version")
	}

	rest := body[5:]

	n, m := binary.Uvarint(rest)
	if m <= 0 {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "series count")
	}

	rest = rest[m:]

	total, m := binary.Uvarint(rest)
	if m <= 0 {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "row count")
	}

	rest = rest[m:]

	if body[4] == sidxPackedRowsVersion {
		if n > uint64(maxInt) || total > uint64(maxInt) {
			return nil, 0, 0, errors.Wrap(errSidxCorrupt, "packed entry count")
		}
		if _, err := readSidxRowLayout(rest, int(n), int(total)); err != nil {
			return nil, 0, 0, err
		}
		return rest, int(n), int(total), nil
	}

	width := uint64(sidxEntryW)
	if body[4] == sidxSingletonVersion {
		if n != total || n == 0 {
			return nil, 0, 0, errors.Wrap(errSidxCorrupt, "invalid singleton counts")
		}
		width = sidxIDBytes
	}
	if body[4] == sidxAssignedVersion {
		if n == 0 || n > total || total > math.MaxUint32 {
			return nil, 0, 0, errors.Wrap(errSidxCorrupt, "invalid assigned series counts")
		}
		width = sidxAssignedEntryBytes
		if n == total {
			width = sidxAssignedIDBytes
		}
	}
	if n > uint64(len(rest))/width || total > uint64(maxInt) {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "entry count")
	}

	if uint64(len(rest)) != n*width {
		return nil, 0, 0, errors.Wrap(errSidxCorrupt, "entry region size")
	}

	return rest, int(n), int(total), nil
}

const maxInt = int(^uint(0) >> 1)

// sidxEntryID returns entry k's series id from a validated entries view.
func sidxEntryID(entries []byte, k int) signal.SeriesID {
	return sidxIDAt(entries, k, sidxEntryW)
}

func sidxIDAt(entries []byte, k, width int) signal.SeriesID {
	if width == sidxAssignedIDBytes || width == sidxAssignedEntryBytes {
		return signal.SeriesID{Lo: binary.BigEndian.Uint64(entries[k*width:])}
	}
	e := (*[sidxIDBytes]byte)(entries[k*width:])
	return signal.SeriesID{Hi: binary.BigEndian.Uint64(e[:8]), Lo: binary.BigEndian.Uint64(e[8:])}
}

// sidxEntryStart returns entry k's run-start row from a validated entries view.
func sidxEntryStart(entries []byte, k int) int {
	return int(binary.BigEndian.Uint32(entries[k*sidxEntryW+16:]))
}

// pagedIndex is the paged form of a part's series index: lookups binary-search the sidecar's raw
// entry bytes, fetched through the backend on demand and held only while at least one fetch is
// reading the part. Between fetches nothing stays pinned in the heap — the bytes live (evictably)
// in the backend read cache, so resident index memory is governed by the cache's byte budget
// rather than the part's series count.
//
// keep marks a backend without the zero-copy [backend.Viewer] capability (a bare cold-tier backend
// with the read cache disabled): re-reading the sidecar per fetch would pay a full object read, so
// the view is kept for the part's lifetime instead — the footprint of the old resident index, and
// no cold-latency regression. With a Viewer (memory backend, or any backend behind
// [backend.Cached]) a reload is a cache-hit view, so dropping is nearly free.
type pagedIndex struct {
	readContext func(context.Context) context.Context
	be          backend.Backend
	key         string
	crc         [4]byte
	n           int // distinct series
	maxRows     int // largest series range, captured while validating the index.
	total       int // rows
	keep        bool
	offset      int64
	fences      []signal.SeriesID
	first, last signal.SeriesID
	bounded     bool
	singletons  bool
	assigned    bool
	packedRows  sidxRowLayout
	compact     []*compactSidxReader

	view atomic.Pointer[[]byte] // validated entries region; nil ⇒ load on next use
}

// entries returns the sidecar's entry bytes, loading (and structurally re-validating) them through
// the backend when dropped. Concurrent loads race benignly (identical immutable content).
func (p *pagedIndex) entries(ctx context.Context) ([]byte, error) {
	if p.readContext != nil {
		ctx = p.readContext(ctx)
	}
	if v := p.view.Load(); v != nil {
		return *v, nil
	}
	if p.compact != nil {
		entries, err := p.compactEntries(ctx)
		if err != nil {
			return nil, err
		}
		p.view.Store(&entries)
		return entries, nil
	}

	data, err := backend.ReadView(ctx, p.be, p.key)
	if err != nil {
		return nil, errors.Wrap(err, "reload series index")
	}

	// Full CRC ran at part open; a reload of the immutable object needs only the O(1) structural
	// checks (all entry accesses are bounds-safe against the returned view either way).
	ents, n, total, err := parseSeriesIndex(data, false)
	if err != nil {
		return nil, err
	}

	singletons := data[4] == sidxSingletonVersion || data[4] == sidxAssignedVersion && n == total
	if n != p.n || total != p.total || [4]byte(data[len(data)-4:]) != p.crc ||
		singletons != p.singletons || (data[4] == sidxAssignedVersion) != p.assigned ||
		(data[4] == sidxPackedRowsVersion) != p.packedRows.enabled() {
		return nil, errors.Wrap(errSidxCorrupt, "reload mismatch")
	}

	if p.packedRows.enabled() {
		dirLen := len(p.packedRows.dir)
		if len(ents) != dirLen+p.packedRows.payloadLen || !bytes.Equal(ents[:dirLen], p.packedRows.dir) {
			return nil, errors.Wrap(errSidxCorrupt, "packed reload directory mismatch")
		}
		if crc32.Checksum(data[:len(data)-4], sidxCRC) != binary.BigEndian.Uint32(p.crc[:]) {
			return nil, errors.Wrap(errSidxCorrupt, "packed reload checksum mismatch")
		}
	}
	p.view.Store(&ents)

	return ents, nil
}

// drop releases the held entries view (unless keep pins it for the part's life). Called when the
// part's last in-flight fetch releases it; a lookup racing the drop simply reloads.
func (p *pagedIndex) drop() {
	if !p.keep {
		p.view.Store(nil)
	}
}

// search returns the entry index of id, or (0, false).
func (p *pagedIndex) search(entries []byte, id signal.SeriesID) (int, bool) {
	if p.assigned {
		return searchAssignedSidx(entries, p.n, p.entryWidth(), id)
	}
	lo, hi := 0, p.n
	width := p.entryWidth()
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		entry := p.entryAt(entries, mid, width)
		high := binary.BigEndian.Uint64(entry[:8])
		switch {
		case high < id.Hi:
			lo = mid + 1
		case high > id.Hi:
			hi = mid
		default:
			switch low := binary.BigEndian.Uint64(entry[8:16]); {
			case low < id.Lo:
				lo = mid + 1
			case low > id.Lo:
				hi = mid
			default:
				return mid, true
			}
		}
	}

	return 0, false
}

func (p *pagedIndex) entryAt(entries []byte, k, width int) *[sidxIDBytes]byte {
	if p.packedRows.enabled() {
		page, local := k/sparseIndexPageEntries, k%sparseIndexPageEntries
		start, _, _, _ := p.packedRows.bounds(page, p.total)
		return (*[sidxIDBytes]byte)(entries[len(p.packedRows.dir)+start+local*sidxIDBytes:])
	}
	return (*[sidxIDBytes]byte)(entries[k*width:])
}

func (p *pagedIndex) idAt(entries []byte, k int) signal.SeriesID {
	if p.assigned {
		return sidxIDAt(entries, k, p.entryWidth())
	}
	entry := p.entryAt(entries, k, p.entryWidth())
	return signal.SeriesID{Hi: binary.BigEndian.Uint64(entry[:8]), Lo: binary.BigEndian.Uint64(entry[8:])}
}

func (p *pagedIndex) entryWidth() int {
	if p.assigned {
		if p.singletons {
			return sidxAssignedIDBytes
		}
		return sidxAssignedEntryBytes
	}
	if p.singletons || p.packedRows.enabled() {
		return sidxIDBytes
	}
	return sidxEntryW
}

// rangeAt returns entry k's row range: [start(k), start(k+1)), with the last run ending at the
// part's row total.
func (p *pagedIndex) rangeAt(entries []byte, k int) rowRange {
	if p.packedRows.enabled() {
		page, local := k/sparseIndexPageEntries, k%sparseIndexPageEntries
		start, end, row, endRow := p.packedRows.bounds(page, p.total)
		dir := len(p.packedRows.dir)
		count := min(sparseIndexPageEntries, p.n-page*sparseIndexPageEntries)
		return sidxRowPageRange(entries[dir+start+count*sidxIDBytes:dir+end], local, count, row, endRow)
	}
	if p.singletons {
		return rowRange{start: k, end: k + 1}
	}
	end := p.total
	if k+1 < p.n {
		end = p.flatStartAt(entries, k+1)
	}

	return rowRange{start: p.flatStartAt(entries, k), end: end}
}

func (p *pagedIndex) flatStartAt(entries []byte, k int) int {
	if p.assigned {
		return int(binary.BigEndian.Uint32(entries[k*sidxAssignedEntryBytes+sidxAssignedIDBytes:]))
	}
	return sidxEntryStart(entries, k)
}

// validSidxEntries checks the invariants every derived row range relies on — ids strictly
// ascending (binary search) and run starts strictly increasing below the row total (so
// [start(k), start(k+1)) never slices out of a decoded column) — rejecting a CRC-valid but
// wrongly-written sidecar rather than trusting it on the read path. One linear pass at part open.
func validSidxEntries(entries []byte, n, total int) bool {
	_, valid := sidxRunBounds(entries, n, total)
	return valid
}

func sidxRunBounds(entries []byte, n, total int) (maxRows int, valid bool) {
	if n == 0 {
		return 0, total == 0
	}

	if len(entries)/n == sidxIDBytes {
		if n != total {
			return 0, false
		}
		previous := sidxIDAt(entries, 0, sidxIDBytes)
		for k := 1; k < n; k++ {
			id := sidxIDAt(entries, k, sidxIDBytes)
			if previous.Compare(id) >= 0 {
				return 0, false
			}
			previous = id
		}
		return 1, true
	}
	if sidxEntryStart(entries, 0) != 0 {
		return 0, false
	}

	for k := 1; k < n; k++ {
		if sidxEntryID(entries, k-1).Compare(sidxEntryID(entries, k)) >= 0 {
			return 0, false
		}

		if sidxEntryStart(entries, k-1) >= sidxEntryStart(entries, k) {
			return 0, false
		}
		maxRows = max(maxRows, sidxEntryStart(entries, k)-sidxEntryStart(entries, k-1))
	}

	last := total - sidxEntryStart(entries, n-1)
	return max(maxRows, last), last > 0
}

// openPagedIndex reads and fully validates the part's series-index sidecar, returning ok=false
// (absent or corrupt sidecar, or a row total disagreeing with the manifest) to send the caller to
// the resident fallback. Range-paged indexes retain only fences after validation; otherwise a
// newly built part could pin the whole object indefinitely without a query to release it.
func openPagedIndex(
	ctx context.Context, b backend.Backend, prefix string, manifestRows int, corrupt *obs.Corruption,
) (*pagedIndex, bool) {
	index, err := loadPagedIndex(ctx, b, prefix, manifestRows)
	if err == nil && (index.packedRows.enabled() || index.assigned) {
		err = errors.Wrap(errSidxCorrupt, "index requires primary manifest")
	}
	if errors.Is(err, errSidxCorrupt) {
		corrupt.Detected(ctx, "series_index", obs.CorruptTolerated)
	}
	return index, err == nil
}

// loadPagedIndex preserves backend errors for parts that require the index.
func loadPagedIndex(ctx context.Context, b backend.Backend, prefix string, manifestRows int) (*pagedIndex, error) {
	key := sidxKey(prefix)
	var data []byte
	var err error
	if !b.IsEphemeral() && backend.RangesNatively(ctx, b, key) {
		data, err = backend.ReadUncached(ctx, b, key)
	} else {
		data, err = backend.ReadView(ctx, b, key)
	}
	if err != nil {
		return nil, errors.Wrap(err, "read series index")
	}

	ents, n, total, err := parseSeriesIndex(data, true)
	if err != nil {
		return nil, err
	}
	if total != manifestRows {
		return nil, errors.Wrap(errSidxCorrupt, "row count differs from manifest")
	}
	var layout sidxRowLayout
	var maxRows int
	var valid bool
	switch data[4] {
	case sidxPackedRowsVersion:
		layout, err = readSidxRowLayout(ents, n, total)
		if err != nil {
			return nil, err
		}
		maxRows, valid = layout.validate(ents, n, total)
		layout.dir = bytes.Clone(layout.dir)
	case sidxAssignedVersion:
		maxRows, valid = assignedRunBounds(ents, n, total)
	default:
		maxRows, valid = sidxRunBounds(ents, n, total)
	}
	if !valid {
		return nil, errors.Wrap(errSidxCorrupt, "invalid series runs")
	}

	_, viewer := b.(backend.Viewer)

	p := &pagedIndex{
		be: b, key: key, n: n, maxRows: maxRows, total: total, keep: !viewer,
		singletons: data[4] == sidxSingletonVersion || data[4] == sidxAssignedVersion && n == total,
		assigned:   data[4] == sidxAssignedVersion, packedRows: layout,
		crc: [4]byte(data[len(data)-4:]), offset: int64(len(data) - 4 - len(ents)),
	}
	if n > 0 {
		p.first, p.last = p.idAt(ents, 0), p.idAt(ents, n-1)
		p.bounded = true
	}
	if n >= indexPageEntries*2 && backend.RangesNatively(ctx, b, p.key) {
		p.keep = false
		p.fences = make([]signal.SeriesID, (n+sparseIndexPageEntries-1)/sparseIndexPageEntries)
		for i := range p.fences {
			p.fences[i] = p.idAt(ents, i*sparseIndexPageEntries)
		}
	}
	if len(p.fences) == 0 {
		p.view.Store(&ents)
	}

	return p, nil
}
