package engine

import (
	"context"
	"encoding/binary"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/mergestream"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/readerpool"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

// A flushed metric part is the series id sort key, the sample timestamp, the sample value, and —
// only when lossy sampling occurred — a scale-factor column, one row per sample, sorted by
// (series, ts).
const (
	colSeries = "series"
	colTs     = "ts"
	colValue  = "value"
	colSF     = "sf" // lossy-sampling weight; absent when no sampling occurred (reader defaults to 1)
)

func idToU128(id signal.SeriesID) chunk.U128 { return chunk.U128{Hi: id.Hi, Lo: id.Lo} }
func u128ToID(u chunk.U128) signal.SeriesID  { return signal.SeriesID{Hi: u.Hi, Lo: u.Lo} }

// rowRange is the half-open row span [start, end) a series occupies in a part.
type rowRange struct{ start, end int }

// partIndex is a part's SeriesID → row-range index, in one of two forms:
//
//   - Resident (ids + starts): a sorted id slice plus a row-start offsets slice, so a lookup is a
//     binary search (O(log series)) with no per-entry overhead — vs a resident map's bucket
//     structure (~3× the payload) which dominated live heap under continuous ingestion. Because
//     rows are sorted by (series, ts), every series occupies one contiguous run and the runs
//     partition [0, rows): series k's range is [starts[k], starts[k+1]), so the resident cost is
//     20 bytes/series (16 id + 4 offset). This is the fallback for parts written without a
//     series-index sidecar. int32 offsets cap a part at ~2.1 G rows; openPart materializes the
//     whole series column in RAM (16 B/row) to build this form, so a part anywhere near that
//     bound (32 GiB of ids) is unrepresentable long before the offset overflows.
//
//   - Paged (paged != nil, ids/starts nil): lookups binary-search the on-disk sidecar's raw
//     fixed-width entries in place (see [pagedIndex]); nothing per-series is pinned in the heap —
//     the index bytes live evictably in the backend read cache, held only while a fetch is
//     reading the part. Because a paged lookup may read through the backend, the index methods
//     take a context and can fail; the resident form never errors.
type partIndex struct {
	ids     []signal.SeriesID
	starts  []int32 // len == len(ids)+1; starts[0] == 0, starts[len(ids)] == total rows
	paged   *pagedIndex
	maxRows int
}

// mayContainID prunes probes outside the validated canonical-ID bounds without reading a page.
func (idx partIndex) mayContainID(id signal.SeriesID) bool {
	if p := idx.paged; p != nil {
		return p.n > 0 && (!p.bounded || (id.Compare(p.first) >= 0 && id.Compare(p.last) <= 0))
	}
	return len(idx.ids) > 0 && id.Compare(idx.ids[0]) >= 0 && id.Compare(idx.ids[len(idx.ids)-1]) <= 0
}

func (idx partIndex) selectedIDRange(ids []signal.SeriesID) (first, end int) {
	var low, high signal.SeriesID
	if p := idx.paged; p != nil {
		if !p.bounded {
			return 0, len(ids)
		}
		low, high = p.first, p.last
	} else {
		if len(idx.ids) == 0 {
			return 0, 0
		}
		low, high = idx.ids[0], idx.ids[len(idx.ids)-1]
	}
	first, _ = slices.BinarySearchFunc(ids, low, signal.SeriesID.Compare)
	end = first + sort.Search(len(ids)-first, func(i int) bool { return ids[first+i].Compare(high) > 0 })
	return first, end
}

// lookup returns id's row range and whether the part holds it.
func (idx partIndex) lookup(ctx context.Context, id signal.SeriesID) (rowRange, bool, error) {
	return idx.lookupPage(ctx, id, indexPageEntries)
}

func (idx partIndex) lookupWithCompactHint(ctx context.Context, id signal.SeriesID, hint compactLookupHint) (rowRange, bool, error) {
	if p := idx.paged; p != nil && p.compact != nil && hint.digest != ([32]byte{}) {
		_, rows, found, err := p.lookupPositionCursor(ctx, id, indexPageEntries, &sidxPositionCursor{hint: hint})
		return rows, found, err
	}
	return idx.lookup(ctx, id)
}

func (idx partIndex) lookupPage(ctx context.Context, id signal.SeriesID, pageEntries int) (rowRange, bool, error) {
	if p := idx.paged; p != nil {
		return p.lookupPage(ctx, id, pageEntries)
	}

	i, ok := slices.BinarySearchFunc(idx.ids, id, signal.SeriesID.Compare)
	if !ok {
		return rowRange{}, false, nil
	}

	return rowRange{start: int(idx.starts[i]), end: int(idx.starts[i+1])}, true, nil
}

// has reports whether the part holds id.
func (idx partIndex) has(ctx context.Context, id signal.SeriesID) (bool, error) {
	if p := idx.paged; p != nil {
		_, ok, err := p.lookup(ctx, id)
		return ok, err
	}

	_, ok := slices.BinarySearchFunc(idx.ids, id, signal.SeriesID.Compare)

	return ok, nil
}

// position is the stable ordinal shared by SIDX and SMAX.
func (idx partIndex) position(ctx context.Context, id signal.SeriesID) (int, bool, error) {
	if p := idx.paged; p != nil {
		pos, _, found, err := p.lookupPosition(ctx, id, indexPageEntries)
		return pos, found, err
	}
	pos, found := slices.BinarySearchFunc(idx.ids, id, signal.SeriesID.Compare)
	return pos, found, nil
}

// warm resolves the paged index's entries, so subsequent [partIndex.has] probes are pure in-memory
// binary searches. It is how the label enumeration keeps its backend I/O off the engine lock: warm
// every part first, then probe under the read lock (the ARCH invariant that the lock is never held
// across object-store I/O).
func (idx partIndex) warm(ctx context.Context) error {
	if p := idx.paged; p != nil {
		_, err := p.entries(ctx)

		return err
	}

	return nil
}

// seriesCount returns the number of distinct series in the part.
func (idx partIndex) seriesCount() int {
	if idx.paged != nil {
		return idx.paged.n
	}

	return len(idx.ids)
}

// forEachID calls fn for every series id in the part, ascending.
func (idx partIndex) forEachID(ctx context.Context, fn func(signal.SeriesID)) error {
	if p := idx.paged; p != nil {
		ents, err := p.entries(ctx)
		if err != nil {
			return err
		}

		for k := range p.n {
			fn(p.idAt(ents, k))
		}

		return nil
	}

	for _, id := range idx.ids {
		fn(id)
	}

	return nil
}

// idSource exposes the part's ascending series ids to a k-way merge. A paged index resolves its
// entries once here, so indexing them afterwards needs neither a context nor an error path.
func (idx partIndex) idSource(ctx context.Context) (partSeriesSource, error) {
	p := idx.paged
	if p == nil {
		return residentSeriesSource{ids: idx.ids, starts: idx.starts}, nil
	}

	ents, err := p.entries(ctx)
	if err != nil {
		return nil, err
	}

	return sidxIDs{ents: ents, index: p}, nil
}

// sidxIDs reads ids straight out of the on-disk sidecar's fixed-width entries, so a merge over a
// paged part materializes no id slice.
type sidxIDs struct {
	ents  []byte
	index *pagedIndex
}

func (s sidxIDs) Len() int                 { return s.index.n }
func (s sidxIDs) At(i int) signal.SeriesID { return s.index.idAt(s.ents, i) }

type partSeriesSource interface {
	mergestream.Source
	RangeAt(i int) rowRange
}

type residentSeriesSource struct {
	ids    []signal.SeriesID
	starts []int32
}

func (s residentSeriesSource) Len() int                 { return len(s.ids) }
func (s residentSeriesSource) At(i int) signal.SeriesID { return s.ids[i] }
func (s residentSeriesSource) RangeAt(i int) rowRange {
	return rowRange{start: int(s.starts[i]), end: int(s.starts[i+1])}
}

func (s sidxIDs) RangeAt(i int) rowRange {
	return s.index.rangeAt(s.ents, i)
}

// forEachRange calls fn for every series in the part with its row range, ascending by id.
func (idx partIndex) forEachRange(ctx context.Context, fn func(signal.SeriesID, rowRange)) error {
	if p := idx.paged; p != nil {
		ents, err := p.entries(ctx)
		if err != nil {
			return err
		}

		for k := range p.n {
			fn(p.idAt(ents, k), p.rangeAt(ents, k))
		}

		return nil
	}

	for i, id := range idx.ids {
		fn(id, rowRange{start: int(idx.starts[i]), end: int(idx.starts[i+1])})
	}

	return nil
}

// intersectMark sets active[i]=true for every ids[i] the part holds. Both id sequences are
// ascending (ids from head.resolve, the index by construction), so a single linear two-pointer
// merge suffices — no per-id binary search. It is the fully-covered-part count shortcut: presence
// in such a part already implies an in-window sample, so no decode is needed.
func (idx partIndex) intersectMark(ctx context.Context, ids []signal.SeriesID, active []bool) error {
	if len(ids) < idx.seriesCount()/64 {
		for i, id := range ids {
			if active[i] {
				continue
			}
			found, err := idx.has(ctx, id)
			if err != nil {
				return err
			}
			active[i] = found
		}
		return nil
	}
	if p := idx.paged; p != nil {
		ents, err := p.entries(ctx)
		if err != nil {
			return err
		}

		i, j := 0, 0
		for i < len(ids) && j < p.n {
			switch c := ids[i].Compare(p.idAt(ents, j)); {
			case c < 0:
				i++
			case c > 0:
				j++
			default:
				active[i] = true
				i++
				j++
			}
		}

		return nil
	}

	i, j := 0, 0
	for i < len(ids) && j < len(idx.ids) {
		switch c := ids[i].Compare(idx.ids[j]); {
		case c < 0:
			i++
		case c > 0:
			j++
		default:
			active[i] = true
			i++
			j++
		}
	}

	return nil
}

// dropView releases a paged index's held entries view (no-op for the resident form). Called when
// the part's last in-flight fetch releases it.
func (idx partIndex) dropView() {
	if idx.paged != nil {
		idx.paged.drop()
	}
}

// rows returns the part's total sample count (the series runs partition [0, rows)).
func (idx partIndex) rows() int {
	if idx.paged != nil {
		return idx.paged.total
	}

	if len(idx.starts) == 0 {
		return 0
	}

	return int(idx.starts[len(idx.starts)-1])
}

// buildPartIndex scans a sorted series column (each distinct id repeated for its contiguous run) and
// records one entry per distinct id — the inverse of the on-disk layout. It is what openPart pays
// once per part open. It counts distinct ids in a first pass so the two output slices are sized
// exactly (no over-allocation and no regrow), keeping the resident footprint to 20 bytes/series.
func buildPartIndex(ids []chunk.U128) partIndex {
	var idx partIndex
	if len(ids) == 0 {
		return idx
	}

	distinct := 1
	for i := 1; i < len(ids); i++ {
		if ids[i] != ids[i-1] {
			distinct++
		}
	}

	idx.ids = make([]signal.SeriesID, distinct)
	idx.starts = make([]int32, distinct+1)

	k := 0
	for i := 0; i < len(ids); {
		j := i + 1
		for j < len(ids) && ids[j] == ids[i] {
			j++
		}

		idx.ids[k] = u128ToID(ids[i])
		idx.starts[k] = int32(i)
		idx.maxRows = max(idx.maxRows, j-i)
		k++
		i = j
	}

	idx.starts[distinct] = int32(len(ids))

	return idx
}

// part is a flushed, immutable metric part: the lazy on-backend [block.PartReader] plus an in-memory
// SeriesID → row-range index ([partIndex]).
type part struct {
	reader *block.PartReader
	be     backend.Backend // for lazily loading the aggregate-pushdown stats sidecar
	// corrupt accounts the lazily loaded sidecars that fail their checks.
	corrupt      *obs.Corruption
	prefix       string
	index        partIndex
	hasSF        bool // the part carries a scale-factor column (sampling occurred); else every weight is 1
	sharedChunks bool

	diskBytes int64 // from the manifest; 0 for a part predating the field, see sizeBytes

	// rollup is the downsampling layout the part's rows have had applied, from its manifest;
	// rollupKnown is false for a part written without one.
	rollup      []DownsampleTier
	rollupKnown bool

	// statsOnce lazily loads the per-series aggregate sidecar (statsKey) on first aggregate query;
	// stats is nil when the sidecar is absent/corrupt or the part is sampled, signaling the
	// aggregate path to fall back to decoding this part.
	statsOnce        sync.Once
	stats            map[signal.SeriesID]SeriesAgg
	statsHeaderOnce  sync.Once
	statsHeaderExact bool

	// marksOnce lazily loads the sparse granule index on the first fetch that can prune with it;
	// granules is nil when the object is absent/corrupt or its granularity does not line up with the
	// part's block framing, which leaves every block a candidate.
	marksOnce sync.Once
	granules  []block.Granule

	// minTime, maxTime are the inclusive unix-ns sample bounds of the part, recorded in the
	// bucket index for time pruning. Set from the flush/merge columns when written and from
	// the index entry when reconstructed (see engine/index.go).
	minTime, maxTime int64
	retentionAt      time.Time
	variable         bool
	countRetained    int64
	countTransient   int64
	countBounded     bool

	// blocks and level are the part's identity in block-number space, carried through the bucket
	// index. They are unset for a part written before that identity existed, which makes it neither
	// contain nor be contained by anything — see [bucketindex.Interval].
	blocks bucketindex.Interval
	level  uint32
	// claim is the ancestry this part holds only jointly with the rest of its split group; unset
	// for every part a merge wrote whole — see [bucketindex.Claim].
	claim bucketindex.Claim
	// term is the ownership term of the tenure that wrote the part ([bucketindex.Entry.Term]).
	term uint64

	// pending is the identity a part this engine just wrote is waiting to be assigned; nil for one
	// opened from an index, whose identity is whatever that index recorded — including the unset
	// one of a part written before format v5. See blockid.go.
	pending *bucketindex.Plan

	// refs counts in-flight fetches reading this part lock-free. A fetch acquires (under the engine
	// lock, while the part is still live) the parts it will read and releases them when done; a retired
	// part is not deleted from the backend until its refs reach zero, so a lock-free read never races a
	// delete.
	refs           atomic.Int32
	readersClosing atomic.Bool
	sharedSeries   *seriesBinding
	sharedClose    sync.Once

	// seriesMaxMu guards seriesMax, the per-series watermarks of [part.forEachSeriesMaxTime]. A
	// mutex rather than a sync.Once so a failed load (a transient backend error) is retried instead
	// of being cached as "this part has no times".
	seriesMaxMu sync.Mutex
	seriesMax   []watermark.Entry

	// identityLoaded records that this part's identity object has already been registered into the
	// head, and identityPresent whether it had one. A reloaded index reuses the handle, and the
	// object is immutable, so the (uncached) read is not repeated per refresh.
	identityLoaded, identityPresent bool
	legacyIdentityKey               string
	metadataMu                      sync.Mutex
	metadata                        *seriesindex.Index
	metadataChecked                 bool
	metadataBounded                 bool
	diskIDsMu                       sync.Mutex
	diskIDsChecked                  bool
	sharedProofMu                   sync.Mutex
	sharedProofLineage              uint64
	idBloom                         atomic.Pointer[partIDBloom]
	diskWatermarkMu                 sync.Mutex
	diskWatermark                   *watermark.Reader
}

func (p *part) acquire() { p.refs.Add(1); p.reader.AcquireReaders() }

// release drops one fetch's hold. When the last in-flight fetch lets go, a paged index's entries
// view is released too, so between fetches the index bytes stay only in the (evictable) backend
// read cache rather than pinned in the heap.
func (p *part) release() {
	p.reader.ReleaseReaders()
	if p.refs.Add(-1) == 0 {
		p.index.dropView()
		if p.readersClosing.Load() {
			_ = p.reader.Close()
			p.releaseSharedSeries()
		}
	}
}

// deletePart removes every backend object of the part at prefix. See [block.DeletePart].
func deletePart(ctx context.Context, b backend.Backend, prefix string) error {
	return block.DeletePart(ctx, b, prefix)
}

// openPart opens the part at prefix and attaches its SeriesID → row-range index: the paged form
// when the series-index sidecar is present and valid — skipping the series-column read and its
// resident decode entirely — else the resident form built by scanning the series column.
func openPart(
	ctx context.Context, b backend.Backend, prefix string, corrupt *obs.Corruption, opts ...block.ReadOption,
) (*part, error) {
	return openMetricPart(ctx, b, prefix, false, corrupt, opts...)
}

func (e *Engine) openPart(ctx context.Context, prefix string) (*part, error) {
	return openMetricPart(ctx, e.cfg.Backend, prefix, e.cfg.AssignedMetricIDs, e.cfg.Obs.Corruption, e.readCompressors)
}

func openMetricPart(ctx context.Context, b backend.Backend, prefix string, assigned bool,
	corrupt *obs.Corruption, opts ...block.ReadOption,
) (*part, error) {
	r, err := block.OpenPart(ctx, b, prefix, opts...)
	if err != nil {
		return nil, err
	}
	if r.Manifest().RequiresAssignedMetricIDs() != assigned {
		_ = r.Close()
		return nil, errors.Wrap(bucketindex.ErrCorrupt, "assigned metric part requires a matching assigned-ID engine")
	}
	variable, shared, err := variableMetricSchema(r)
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	idx, err := openSamplePartIndex(ctx, b, prefix, r, corrupt)
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	return newSamplePart(ctx, b, prefix, r, idx, corrupt, variable, shared), nil
}

func newSamplePart(
	ctx context.Context, b backend.Backend, prefix string, r *block.PartReader, idx partIndex, corrupt *obs.Corruption,
	variable, shared bool,
) *part {
	rollup, rollupKnown := appliedRollup(r.Manifest().Rollup)

	p := &part{
		reader:      r,
		be:          b,
		corrupt:     corrupt,
		prefix:      prefix,
		index:       idx,
		hasSF:       slices.Contains(r.ColumnNames(), colSF),
		diskBytes:   r.Manifest().DiskBytes,
		rollup:      rollup,
		rollupKnown: rollupKnown,
	}
	p.variable, p.sharedChunks = variable, shared
	p.countRetained, p.countTransient, p.countBounded = r.Int64ScanBound(ctx, colTs)

	if desc, ok := r.ColumnDescByName(colTs); ok && desc.Kind == block.KindInt64 && desc.Const {
		p.countBounded = true
	}
	if !p.countBounded {
		if desc, ok := r.ColumnDescByName(colTs); ok && desc.Blocked && desc.Framed && !desc.Const {
			if d, err := r.ColumnBlocks(ctx, colTs); err == nil {
				p.countRetained, p.countTransient, p.countBounded = d.Int64StreamBound()
			}
		}
	}
	return p
}

func openSamplePartIndex(
	ctx context.Context, b backend.Backend, prefix string, r *block.PartReader, corrupt *obs.Corruption,
) (partIndex, error) {
	_, hasSeriesColumn := r.ColumnDescByName(colSeries)
	requiresIndex := r.Manifest().RequiresSeriesIndex()
	if hasSeriesColumn == requiresIndex || r.Manifest().RequiresPackedSeriesRows() && !requiresIndex {
		return partIndex{}, errors.Wrap(block.ErrCorrupt, "manifest version and series column disagree")
	}

	if requiresIndex {
		return openPrimarySeriesIndex(ctx, b, prefix, r)
	}
	if paged, ok := openPagedIndex(r.ReaderContext(ctx), b, prefix, r.RowCount(), corrupt); ok {
		if readerpool.Supported(b) {
			paged.readContext = r.ReaderContext
		}
		return partIndex{paged: paged}, nil
	}
	col, err := r.Column(ctx, colSeries)
	if err != nil {
		return partIndex{}, err
	}
	ids, err := col.ID128(nil)
	if err != nil {
		return partIndex{}, err
	}
	return buildPartIndex(ids), nil
}

func openPrimarySeriesIndex(ctx context.Context, b backend.Backend, prefix string, r *block.PartReader) (partIndex, error) {
	paged, err := loadPrimaryPagedIndex(r.ReaderContext(ctx), b, prefix, r.Manifest())
	if errors.Is(err, errSidxCorrupt) {
		return partIndex{}, errors.Wrapf(block.ErrCorrupt, "primary series index: %v", err)
	}
	if err != nil {
		return partIndex{}, err
	}
	if paged.assigned != r.Manifest().RequiresAssignedMetricIDs() {
		return partIndex{}, errors.Wrap(block.ErrCorrupt, "manifest and assigned series index disagree")
	}
	keep := false
	defer func() {
		if !keep {
			paged.closeCompact()
		}
	}()
	if paged.packedRows.enabled() != r.Manifest().RequiresPackedSeriesRows() {
		return partIndex{}, errors.Wrap(block.ErrCorrupt, "manifest and packed series index disagree")
	}
	digest := bindOrdinalMetadata(r.ManifestDigest(), paged.crc)
	if err := readSeriesReference(ctx, r, b, prefix, digest); err != nil {
		// The identity binding is required metadata. Preserve its fatal load classification
		// when it is checked here before prepareSharedPart can run.
		return partIndex{}, errors.Join(errSharedSeriesReference, err)
	}
	if readerpool.Supported(b) {
		paged.readContext = r.ReaderContext
	}
	keep = true
	return partIndex{paged: paged}, nil
}

// Inline metadata predates duplicate-safe stats. The optional sidecar identifies newer writers.
func (p *part) hasExactInlineStats(ctx context.Context) bool {
	p.statsHeaderOnce.Do(func() {
		if p.be == nil {
			return
		}
		ctx := p.reader.ReaderContext(ctx)
		key := statsKey(p.prefix)
		if !backend.RangesNatively(ctx, p.be, key) {
			return
		}
		raw, err := backend.ReadViewAt(ctx, p.be, key, 0, 4)
		p.statsHeaderExact = err == nil && len(raw) == 4 && binary.BigEndian.Uint32(raw) == statsMagic
	})
	return p.statsHeaderExact
}

// seriesStat returns id's precomputed aggregate from the part's stats sidecar, lazily loading it.
// ok is false when the sidecar is absent, corrupt, or the part is sampled — the caller then decodes.
func (p *part) seriesStat(ctx context.Context, id signal.SeriesID) (SeriesAgg, bool) {
	p.statsOnce.Do(func() {
		if p.be == nil || p.hasSF {
			return
		}

		data, err := p.be.Read(p.reader.ReaderContext(ctx), statsKey(p.prefix))
		if err != nil {
			return // absent ⇒ fall back to decode
		}

		m, err := p.decodePartStats(p.reader.ReaderContext(ctx), data)
		if err != nil {
			if !errors.Is(err, errStatsUnverified) {
				p.corrupt.Detected(ctx, "series_stats", obs.CorruptTolerated)
			}
			return
		}

		p.stats = m
	})

	if p.stats == nil {
		return SeriesAgg{}, false
	}

	a, ok := p.stats[id]

	return a, ok
}

// compressedAt returns the block-compression algorithm and level the part's value column was written
// with (representative of the part — all columns share the writer's default profile). It is the
// basis for the recompression fixed point: a part already at the target algorithm and level is not
// rewritten again.
func (p *part) compressedAt() (compress.Algorithm, compress.Level) {
	if c, ok := p.reader.ColumnDescByName(colValue); ok {
		return c.Compress, c.Level
	}

	return compress.AlgorithmNone, 0
}

// rows returns the part's total sample count (its series ranges partition [0, rows)).
func (p *part) rows() int {
	return p.index.rows()
}

// sizeBytes is the part's size on disk, the unit the merge cap and the size tiers are expressed in.
// A part predating the manifest field falls back to the uncompressed row estimate — the quantity
// the cap used to be in, so it tiers and seals as before — and gets a real size on first merge.
func (p *part) sizeBytes() int64 {
	if p.diskBytes > 0 {
		return p.diskBytes
	}

	return int64(p.rows()) * partRowBytes
}

// colNeed selects which of a part's columns a decode materializes beyond the always-decoded
// timestamp column. A query reading only sample existence/time (count, count_over_time) needs no
// values; one reading samples (raw selection, rate, aggregates) needs the value column — and the
// scale-factor column when the part carries one. The zero value decodes timestamps only, skipping
// the Gorilla-XOR value decode that such queries never read.
type colNeed struct {
	values bool
}

// decodedPart is a part's columns decoded once: the timestamp column plus the value column (and the
// scale factors when present) when the decode requested them, indexed by the part's per-series row
// ranges. One decode is shared across every series a fetch or merge reads from the part — decoding
// the whole column is O(rows), so doing it per series would be O(series × rows), the dominant fetch
// allocation.
type decodedPart struct {
	ts   []int64
	vals []float64
	sf   []float64 // nil when the part has no scale-factor column (every weight is 1)
	// haveValues reports whether the value (and scale-factor) columns are decoded. A ts-only decode
	// (colNeed{}) leaves them unpopulated and haveValues false; the cross-fetch decode cache reads
	// it to tell a ts-only entry from a full one, so a later value-needing query never slices an
	// absent value column out of a ts-only cache hit.
	haveValues bool
	// pooled marks a decodedPart whose slices came from the engine's decode-buffer pool (the
	// no-cross-fetch-cache path). The fetch returns it to the pool on releaseParts; safe because the
	// merge copies values out, so no result batch aliases these slices.
	pooled bool
}

// decodeFunc decodes a part's columns — either plainly ([decodePart]) or via the engine's
// cross-fetch decode cache ([Engine.decodeOf]).
type decodeFunc func(context.Context, *part) (*decodedPart, error)

// decodePart decodes p (all columns) with no caching — used by the merge path, whose source parts
// are about to be retired and so must not populate the decode cache.
func decodePart(ctx context.Context, p *part) (*decodedPart, error) {
	return p.decode(ctx, colNeed{values: true})
}

// seriesWatermarks returns, in the index's ascending id order, the newest timestamp each series has
// in this part: the per-series durability watermark the replica refresh trims against. Resolved once
// and held for the part's life — parts are immutable, and a reloaded index reuses the handle, so a
// replica pays this per part rather than per refresh.
func (p *part) seriesWatermarks(ctx context.Context) ([]watermark.Entry, error) {
	p.seriesMaxMu.Lock()
	defer p.seriesMaxMu.Unlock()

	if p.seriesMax != nil {
		return p.seriesMax, nil
	}

	out, ok := p.sidecarWatermarks(ctx)
	if !ok {
		var err error
		if out, err = p.seriesMaxTimes(ctx); err != nil {
			return nil, err
		}
	}

	p.seriesMax = out

	return out, nil
}

// sidecarWatermarks reads the watermark sidecar written beside the part. ok is false when it is
// absent (a part written by a build without it), corrupt, or does not cover the part's series — the
// caller then decodes the timestamp column.
func (p *part) sidecarWatermarks(ctx context.Context) ([]watermark.Entry, bool) {
	if p.be == nil {
		return nil, false
	}

	data, err := p.be.Read(p.reader.ReaderContext(ctx), watermark.Key(p.prefix))
	if err != nil {
		return nil, false
	}

	if watermark.IsOrdinal(data) {
		return p.decodeOrdinalWatermarks(ctx, data)
	}
	ents, err := watermark.Decode(data)
	if err != nil || len(ents) != p.index.seriesCount() {
		return nil, false
	}

	return ents, true
}

// seriesMaxTimes computes the watermarks from the part's timestamp column: the fallback for a part
// written without the sidecar. It is a whole-column read and decode, which is why the result is
// cached rather than recomputed per refresh.
func (p *part) seriesMaxTimes(ctx context.Context) ([]watermark.Entry, error) {
	dec, err := p.decode(ctx, colNeed{})
	if err != nil {
		return nil, errors.Wrapf(err, "decode timestamps of part %q", p.prefix)
	}

	out := make([]watermark.Entry, 0, p.index.seriesCount())

	// Scanning each run rather than reading its last row: rows are (series, ts)-ordered as written,
	// but the watermark decides what a replica may delete, so it does not rest on an ordering the
	// part itself does not enforce.
	err = p.index.forEachRange(ctx, func(id signal.SeriesID, r rowRange) {
		newest := minInt64
		for _, t := range dec.ts[min(r.start, len(dec.ts)):min(r.end, len(dec.ts))] {
			newest = max(newest, t)
		}

		out = append(out, watermark.Entry{ID: id, Max: newest})
	})
	if err != nil {
		return nil, err
	}

	// forEachRange pinned a paged index's entry view. No fetch is reading the part (a refresh holds
	// the engine lock, under which fetches acquire), so hand the bytes back to the read cache rather
	// than keeping them resident for the part's life.
	if p.refs.Load() == 0 {
		p.index.dropView()
	}

	return out, nil
}

// seriesWatermark returns the watermark this part records for series id; ok is false when the part
// does not hold id.
func (p *part) seriesWatermark(ctx context.Context, id signal.SeriesID) (t int64, ok bool, err error) {
	ents, err := p.seriesWatermarks(ctx)
	if err != nil {
		return 0, false, err
	}

	i, ok := slices.BinarySearchFunc(ents, id, func(e watermark.Entry, id signal.SeriesID) int { return e.ID.Compare(id) })
	if !ok {
		return 0, false, nil
	}

	return ents[i].Max, true, nil
}

// forEachSeriesMaxTime calls fn for every series in the part with its newest timestamp there.
func (p *part) forEachSeriesMaxTime(ctx context.Context, fn func(signal.SeriesID, int64)) error {
	ents, err := p.seriesWatermarks(ctx)
	if err != nil {
		return err
	}

	for _, e := range ents {
		fn(e.ID, e.Max)
	}

	return nil
}

// decode reads and decodes the part's timestamp column (and, when need.values, the value/sf columns)
// once.
func (p *part) decode(ctx context.Context, need colNeed) (*decodedPart, error) {
	return p.decodeInto(ctx, nil, need)
}

// decodeInto decodes the part's columns per need, reusing reuse's slices as decode destinations when
// reuse is non-nil (so a pooled buffer of sufficient capacity is filled without allocating). reuse ==
// nil allocates fresh. A ts-only decode (need.values false) skips the value/sf columns entirely and,
// on the reuse path, leaves reuse's value/sf buffers intact (unread, since haveValues is false) so
// their capacity survives for the next value-needing decode that reuses the slot. Returns reuse
// (mutated) or a new decodedPart.
func (p *part) decodeInto(ctx context.Context, reuse *decodedPart, need colNeed) (*decodedPart, error) {
	var tsDst []int64

	var valDst, sfDst []float64

	if reuse != nil {
		tsDst = reuse.ts[:0]

		if need.values {
			valDst, sfDst = reuse.vals[:0], reuse.sf[:0]
		}
	}

	tsCol, err := p.reader.Column(ctx, colTs)
	if err != nil {
		return nil, err
	}

	ts, err := tsCol.Int64(tsDst)
	if err != nil {
		return nil, err
	}

	var vals, sf []float64

	if need.values {
		if vals, sf, err = p.decodeValueCols(ctx, valDst, sfDst); err != nil {
			return nil, err
		}
	}

	if reuse == nil {
		return &decodedPart{ts: ts, vals: vals, sf: sf, haveValues: need.values}, nil
	}

	reuse.ts, reuse.haveValues = ts, need.values

	if need.values {
		reuse.vals, reuse.sf = vals, sf
	}

	return reuse, nil
}

// decodeRangesInto decodes only the column blocks spanning ranges (the matched series' row runs) into
// reuse — the series-skip path: a query touching a fraction of a part's series decodes a fraction of
// its column blocks instead of the whole column. The returned columns are full-length with only the
// spanned blocks populated; the caller reads only the matched series' rows, which lie in those blocks.
// A nil ranges, or a part whose ts column is not blocked (a pre-block part, or a tiny constant column),
// falls back to the whole-column decode.
func (p *part) decodeRangesInto(ctx context.Context, reuse *decodedPart, need colNeed, ranges []rowRange) (*decodedPart, error) {
	if p.variable && ranges != nil {
		return p.decodeChunkRanges(ctx, reuse, need, ranges)
	}
	if ranges == nil {
		return p.decodeInto(ctx, reuse, need)
	}

	tsCol, err := p.reader.Column(ctx, colTs)
	if err != nil {
		return nil, err
	}

	if !tsCol.Blocked() {
		return p.decodeInto(ctx, reuse, need)
	}

	blockRows, err := tsCol.BlockRows()
	if err != nil {
		return nil, err
	}

	blocks := neededBlocks(ranges, blockRows, p.rows())

	var tsDst []int64

	var valDst, sfDst []float64

	if reuse != nil {
		tsDst, valDst, sfDst = reuse.ts, reuse.vals, reuse.sf
	}

	ts, err := tsCol.DecodeBlocksInt64(tsDst, blocks)
	if err != nil {
		return nil, err
	}

	var vals, sf []float64

	if need.values {
		if vals, sf, err = p.decodeValueBlocks(ctx, valDst, sfDst, blocks); err != nil {
			return nil, err
		}
	}

	if reuse == nil {
		return &decodedPart{ts: ts, vals: vals, sf: sf, haveValues: need.values}, nil
	}

	reuse.ts, reuse.haveValues = ts, need.values

	if need.values {
		reuse.vals, reuse.sf = vals, sf
	}

	return reuse, nil
}

// decodeValueBlocks decodes the given blocks of the value column (and the sf column when present)
// into the reusable destinations, the series-skip analog of [part.decodeValueCols].
func (p *part) decodeValueBlocks(ctx context.Context, valDst, sfDst []float64, blocks []int) (vals, sf []float64, err error) {
	valCol, err := p.reader.Column(ctx, colValue)
	if err != nil {
		return nil, nil, err
	}

	if vals, err = valCol.DecodeBlocksFloat64(valDst, blocks); err != nil {
		return nil, nil, err
	}

	if !p.hasSF {
		return vals, nil, nil
	}

	sfCol, err := p.reader.Column(ctx, colSF)
	if err != nil {
		return nil, nil, err
	}

	if sf, err = sfCol.DecodeBlocksFloat64(sfDst, blocks); err != nil {
		return nil, nil, err
	}

	return vals, sf, nil
}

// granuleTimes returns the part's per-block sample-time bounds, lazily loading the marks index.
// Marks are built at the part's block granularity, so granule b bounds block b and a caller prunes
// by indexing. nil ⇒ the index is unusable and no block can be pruned.
//
// Rows are sorted by (series, ts), so a granule's bounds are not monotonic across the part — but
// within one series' row range they are, which is where the pruning is applied.
func (p *part) granuleTimes(ctx context.Context) []block.Granule {
	if p.variable {
		return nil
	}
	p.marksOnce.Do(func() {
		if p.reader == nil {
			return
		}

		man := p.reader.Manifest()
		if man.GranuleSize <= 0 {
			return
		}

		m, err := p.reader.Marks(ctx)
		if err != nil || m.GranuleSize != man.GranuleSize {
			if errors.Is(err, block.ErrCorrupt) {
				p.corrupt.Detected(ctx, "marks", obs.CorruptTolerated)
			}

			return // absent/corrupt ⇒ prune nothing
		}

		if !p.validMarks(m) {
			return
		}

		p.granules = m.Granules
	})

	return p.granules
}

func (p *part) validMarks(m block.Marks) bool {
	if p.reader == nil {
		return false
	}
	man := p.reader.Manifest()
	if p.variable {
		return false
	}

	return man.GranuleSize > 0 && m.GranuleSize == man.GranuleSize &&
		len(m.Granules) == (man.RowCount+man.GranuleSize-1)/man.GranuleSize
}

// blockInWindow reports whether block b can hold a sample in [start, end], from the part's granule
// bounds. A block outside gran (an unusable or short index) is always a candidate, so pruning can
// only ever remove blocks it can prove empty.
func blockInWindow(gran []block.Granule, b int, start, end int64) bool {
	if b < 0 || b >= len(gran) {
		return true
	}

	g := gran[b]

	return g.MaxKey >= start && g.MinKey <= end
}

// windowBlocks returns the blocks of a part that the given row ranges span **and** whose granule
// bounds can hold a sample in [start, end], together with the number of matched rows lying inside
// those blocks. Both halves come from one pass because the decode estimate needs both and they walk
// the same ranges.
//
// It is deliberately O(blocks the ranges touch), never O(blocks in the part): a billion-row part
// holds millions of granules, and an intermediate sized to the part (a seen/keep bitmap) allocated
// and scanned megabytes per query no matter how selective the query was — which made the fixed cost
// of a fetch scale with part size rather than with the answer.
//
// gran nil ⇒ nothing is pruned. Rows are counted per range against every surviving block it
// overlaps, so a block two ranges share is counted once per range (the rows differ) while the block
// list still names it once.
func windowBlocks(
	ranges []rowRange, blockRows, totalRows int, gran []block.Granule, start, end int64,
) ([]int, int64) {
	if blockRows <= 0 || totalRows == 0 {
		return nil, 0
	}

	nBlocks := (totalRows + blockRows - 1) / blockRows

	// The ranges come from the matched series in index order, and a part is (series, ts)-sorted, so
	// they normally ascend and one high-water mark dedups the block list without sorting. A caller that
	// passes them out of order still gets a correct answer, at the cost of a sort.
	ordered := true

	for i := 1; i < len(ranges); i++ {
		if ranges[i].start < ranges[i-1].start {
			ordered = false

			break
		}
	}

	var (
		out     []int
		rows    int64
		emitted = -1
	)

	for _, rng := range ranges {
		if rng.start >= rng.end {
			continue
		}

		first := rng.start / blockRows
		last := min((rng.end-1)/blockRows, nBlocks-1)

		for b := first; b <= last; b++ {
			if !blockInWindow(gran, b, start, end) {
				continue
			}

			blockStart := b * blockRows

			if lo, hi := max(rng.start, blockStart), min(rng.end, blockStart+blockRows); lo < hi {
				rows += int64(hi - lo)
			}

			if !ordered || b > emitted {
				out = append(out, b)
			}
		}

		if last > emitted {
			emitted = last
		}
	}

	if !ordered {
		slices.Sort(out)
		out = slices.Compact(out)
	}

	return out, rows
}

// neededBlocks returns the sorted block indices that ranges span, for a column of totalRows rows
// blocked at blockRows — the blocks a series-skip decode must materialize, with no time pruning.
// The whole-part decode path uses it: it fills a part-sized buffer whose consumers read by row
// index, so a block skipped there would leave a hole rather than save work.
func neededBlocks(ranges []rowRange, blockRows, totalRows int) []int {
	blocks, _ := windowBlocks(ranges, blockRows, totalRows, nil, minInt64, maxInt64)

	return blocks
}

// decodeValueCols decodes the value column — and the scale-factor column when the part carries one —
// into the given reusable destinations (empty-but-capacity slices on the pooled path, nil for a fresh
// decode), returning the decoded slices.
func (p *part) decodeValueCols(ctx context.Context, valDst, sfDst []float64) (vals, sf []float64, err error) {
	valCol, err := p.reader.Column(ctx, colValue)
	if err != nil {
		return nil, nil, err
	}

	if vals, err = valCol.Float64(valDst); err != nil {
		return nil, nil, err
	}

	if !p.hasSF {
		return vals, nil, nil
	}

	sfCol, err := p.reader.Column(ctx, colSF)
	if err != nil {
		return nil, nil, err
	}

	if sf, err = sfCol.Float64(sfDst); err != nil {
		return nil, nil, err
	}

	return vals, sf, nil
}

// mergeSeriesInto adds series row-range rng's samples within [start, end] to m, slicing the
// already-decoded columns (no per-series decode or allocation). layout is the part's recorded rollup.
func (d *decodedPart) mergeSeriesInto(rng rowRange, m *sampleMerge, layout []DownsampleTier, start, end int64) {
	var sf []float64
	if d.sf != nil {
		sf = d.sf[rng.start:rng.end]
	}

	m.add(d.ts[rng.start:rng.end], d.vals[rng.start:rng.end], sf, layout, start, end)
}

// partDecodeCache memoizes one [decodedPart] per part for the lifetime of a single fetch or
// merge, so a part is read from the backend and decoded exactly once however many series read
// it. It is not safe for concurrent use; each fetch/merge owns its own cache.
type partDecodeCache map[*part]*decodedPart

// get returns p's decoded columns, decoding (via decode) and memoizing them on first use within
// the operation. decode is [decodePart] for a merge or [Engine.decodeOf] for a fetch (the latter
// consults the cross-fetch decode cache).
func (c partDecodeCache) get(ctx context.Context, p *part, decode decodeFunc) (*decodedPart, error) {
	if d, ok := c[p]; ok {
		return d, nil
	}

	d, err := decode(ctx, p)
	if err != nil {
		return nil, err
	}

	c[p] = d

	return d, nil
}

func (p *part) closeReaders() {
	p.readersClosing.Store(true)
	if p.refs.Load() == 0 {
		_ = p.reader.Close()
		p.releaseSharedSeries()
	}
}

func (p *part) releaseSharedSeries() {
	p.sharedClose.Do(func() {
		p.sharedSeries.release()
		if p.index.paged != nil {
			p.index.paged.closeCompact()
		}
	})
}

func (e *Engine) closePartReadersLocked() {
	for _, g := range e.pressureGenerations {
		closePartReaders(g.parts)
		g.parts, g.ready = nil, false
		g.head.buildRetained = 0
	}
	for _, p := range e.foreignParts {
		p.closeReaders()
	}
	for _, parts := range [][]*part{e.parts, e.retiring} {
		for _, p := range parts {
			p.closeReaders()
		}
	}
}
