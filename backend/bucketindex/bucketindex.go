// Package bucketindex maintains a compact, incremental index of the immutable parts under a
// key prefix, so a stateless reader enumerates a tenant's parts (and prunes them by time)
// from a single object instead of a full, expensive bucket LIST (DESIGN.md §11, the
// object-store-native read path). The index is itself a backend object, rewritten as parts
// are added by flush/merge and removed by retention.
//
// The on-disk form is a small, versioned binary blob (see [Index.AppendBinary] /
// [Decode]); it is fuzzed for decode safety and golden-tested for format stability.
package bucketindex

import (
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

// Object is the conventional backend key, relative to a prefix, under which the index is
// stored. Callers join it with the tenant/signal prefix, e.g. "default/metrics/" + Object.
const Object = "bucket-index.bin"

// Entry describes one immutable part: its key prefix (the part's object-group root, e.g.
// "default/metrics/0000000001") and the inclusive unix-nanosecond time range of its samples,
// used to prune parts that cannot intersect a query window.
type Entry struct {
	Prefix  string
	MinTime int64
	MaxTime int64
	// Blocks is the exact set of block numbers this part covers and Level its merge depth: a flush
	// writes {n} at level 0, a merge writes the union of what its inputs covered, above them. The
	// two together make supersession decidable from identity alone — see [Entry.Supersedes]. Both
	// are unset in a part written before format v5, which carries neither. Added in format v5; the
	// set (rather than a hull) and the gap list in format v6.
	Blocks Interval
	Level  uint32
	// Claim is the ancestry this part holds only jointly with the rest of its split group — unset
	// for every part a merge wrote whole, which is nearly all of them. See [Claim]. Added in
	// format v6.
	Claim Claim
	// Term is the ownership term of the tenure that wrote this part. It is what tells apart two
	// parts of one identity — two owners that merged the same inputs either side of a handoff — and
	// resolves them to the later tenure (see [Lineage.Subsumes]). Zero for a writer with no cluster,
	// and for every part an index written before format v7 names. Added in format v7.
	Term uint64
	// Rollup is the downsampling layout the part's rows have had applied, as its manifest records
	// it; nil is unknown: a part whose manifest carries none, or an entry written before format v8,
	// until the part is opened and its next commit fills it in. It is carried here so a writer can
	// check a rival's layout against its own without opening the rival's part. Added in format v8.
	Rollup *Rollup
	// Hole marks this entry as an acknowledged loss rather than a part: the writer owed a repair
	// for these blocks, no owner could supply them, and it committed this in their place so the
	// obligation stops blocking reads. It names no objects and holds no rows.
	//
	// The flag lives on the entry, not in a side list, because every reader already carries the
	// entry: a hole a read path forgot to join against would be indistinguishable from an empty
	// part, which turns acknowledged loss back into silent loss. Added in format v5.
	Hole bool
}

// Data reports whether the entry names a real part — anything a read may open, a merge may
// consume, a peer may copy. A hole is the one entry that does not.
func (e Entry) Data() bool { return !e.Hole }

// Index is the set of parts under a prefix, kept sorted by [Entry.Prefix]. The zero value is
// a valid empty index.
type Index struct {
	Entries []Entry
	// FlushedEpoch is the *anonymous* writer's WAL flush watermark: the highest flush generation
	// it has durably persisted into these parts (0 if unused). Read and written through
	// [Index.WriterEpoch] / [Index.SetWriterEpoch] with an empty writer id — a single-writer
	// engine, and every writer of a pre-v4 index, which had no other slot. Added in format v2.
	FlushedEpoch uint64
	// Generation orders index states — see [Generation], which is the whole of why it exists.
	// Zero in an index written before format v3, which is below every generation a writer
	// produces. Added in format v3.
	Generation Generation
	// Removed are the parts this writer deliberately took out, newest-bounded — see [Removal].
	// Kept sorted by prefix. Added in format v3.
	Removed []Removal
	// Epochs are the named writers' WAL flush watermarks, one slot each — see [WriterEpoch], which
	// is the whole of why the watermark cannot be a single number. Kept sorted by writer id.
	// Added in format v4.
	Epochs []WriterEpoch
	// Wanted are the parts this writer holds no readable copy of and owes a repair for — see
	// [Want]. Kept sorted by prefix. A part leaves [Index.Entries] only into [Index.Removed] or
	// into here. Added in format v5.
	Wanted []Want
	// LostParts counts the holes this shard's writers have ever committed — parts no owner could
	// supply, acknowledged as lost (see [Entry.Hole]). It only ever rises: a writer carries the
	// value it read forward and takes the maximum when it rebases on a rival's commit, so it is a
	// cluster-visible fact rather than a per-node level a restart resets. Added in format v5.
	LostParts uint64
	// AllocatedBlocks is the highest block ever handed out under this prefix — the allocation
	// high-water mark [Index.NextBlock] runs above. It is separate from anything the live set says,
	// because the live set shrinks and identity must not: see [Index.NextBlock]. Added in format v6,
	// as a term-0 number; a [Block] since format v7.
	AllocatedBlocks Block
	// Catalog is the lineage of every split group this shard's writers committed, newest
	// [MaxLineage] kept, sorted by group — see [Index.RecordLineage], which is the whole of why it
	// outlives the entries that carried each claim. Added in format v8.
	Catalog []Claim
	// SeriesRoots names immutable identity-only runs, independent of sample lineage.
	// Roots are kept sorted by prefix; retired roots are excluded.
	SeriesRoots []SeriesRoot
	// CompactMetricMetadata fences readers that predate ordinal sidecars and descriptor WAL references.
	CompactMetricMetadata bool
	// MetricFeatures records features that require catalog-aware readers.
	MetricFeatures MetricFeature
	// MetricRefHighWater is the greatest metric series reference reserved in this catalog.
	MetricRefHighWater MetricSeriesRef
	// MetricCollisionHighWater is the largest collision ID assigned in this shard.
	MetricCollisionHighWater signal.MetricSeriesID
	// MetricSeriesRanges binds reserved references to descriptors in canonical ID order.
	MetricSeriesRanges []MetricSeriesRange
	// RetiredSeriesRoots prevents stale catalog rebases from resurrecting compacted runs.
	RetiredSeriesRoots []SeriesRoot
}

// Add inserts e, replacing any existing entry with the same prefix, keeping the index sorted.
func (ix *Index) Add(e Entry) {
	i, found := slices.BinarySearchFunc(ix.Entries, e, func(a, b Entry) int {
		return strings.Compare(a.Prefix, b.Prefix)
	})
	if found {
		ix.Entries[i] = e

		return
	}

	ix.Entries = slices.Insert(ix.Entries, i, e)
}

// Remove deletes the entry with the given prefix, reporting whether one was removed.
func (ix *Index) Remove(prefix string) bool {
	i, found := slices.BinarySearchFunc(ix.Entries, Entry{Prefix: prefix}, func(a, b Entry) int {
		return strings.Compare(a.Prefix, b.Prefix)
	})
	if !found {
		return false
	}

	ix.Entries = slices.Delete(ix.Entries, i, i+1)

	return true
}

// Overlapping returns, in index order, the parts whose time range intersects the inclusive
// window [start, end]. It is the read-path prune: only these parts need to be opened.
func (ix *Index) Overlapping(start, end int64) []Entry {
	var out []Entry
	for i := range ix.Entries {
		if e := &ix.Entries[i]; e.MinTime <= end && e.MaxTime >= start {
			out = append(out, *e)
		}
	}

	return out
}

const (
	magic0, magic1 = 'B', 'I'

	// v9 appends immutable series roots. Writers without roots retain the v8 layout.
	// v8 adds each entry's rollup layout, behind a flag bit, and appends the lineage catalog.
	//
	// v7 scopes every block to the ownership term that allocated it (a [Block] is a term and a
	// number), and adds the writing tenure's term to entries and wants. A v6 block is read as term 0.
	//
	// v6 turns the block interval into an exact set (bounds plus gaps), adds the split-group claim
	// to entries and wants, and appends the allocation high-water mark. v5 (the block interval,
	// level and the wanted list), v4 (the per-writer flush watermarks), v3 (Generation + Removed),
	// v2 (the anonymous epoch only) and v1 (neither) still decode.
	//
	// A v5 interval is a hull, and what it covered is unknowable once decoded, so it is read as the
	// contiguous set of its bounds — the meaning it had when it was written. Such an entry can
	// still claim a block no part held; a merge rewriting it produces an exact set. A v5 index also
	// carries no high-water mark, so the first v6 commit seeds one from what that index still
	// names: a shard already emptied under v5 restarts its numbering once, and never again.
	//
	// Reading is backward compatible; writing is not. [Decode] rejects any version above this one,
	// so a node on pre-v5 code cannot read an index this one writes: every node that reads a given
	// index must be upgraded together. See backend/ARCH.md for the blast radius per deployment.
	version = 14
)

// AppendBinary appends the versioned binary encoding of the index to dst (append-style for
// buffer reuse). SeriesRoots must be canonical; use [Index.AddSeriesRoot] or [MergeSeriesRoots].
func (ix *Index) AppendBinary(dst []byte) []byte {
	ver := byte(8)
	if len(ix.SeriesRoots) > 0 {
		ver = 9
	}
	if len(ix.RetiredSeriesRoots) > 0 {
		ver = 10
	}
	if ix.CompactMetricMetadata {
		ver = 11
	}
	if ix.MetricFeatures != 0 || ix.MetricRefHighWater != 0 {
		ver = 12
	}
	if len(ix.MetricSeriesRanges) != 0 {
		ver = 13
		if slices.ContainsFunc(ix.MetricSeriesRanges, func(r MetricSeriesRange) bool { return r.Term != 0 }) {
			ver = 14
		}
	}
	dst = append(dst, magic0, magic1, ver)
	dst = binary.AppendUvarint(dst, uint64(len(ix.Entries)))
	for i := range ix.Entries {
		e := &ix.Entries[i]
		dst = binary.AppendUvarint(dst, uint64(len(e.Prefix)))
		dst = append(dst, e.Prefix...)
		dst = binary.AppendVarint(dst, e.MinTime)
		dst = binary.AppendVarint(dst, e.MaxTime)
		dst = appendInterval(dst, e.Blocks)
		dst = binary.AppendUvarint(dst, uint64(e.Level))
		dst = binary.AppendUvarint(dst, entryFlags(*e))
		dst = appendClaim(dst, e.Claim)
		dst = binary.AppendUvarint(dst, e.Term)
		dst = appendRollup(dst, e.Rollup)
	}

	dst = binary.AppendUvarint(dst, ix.FlushedEpoch)
	dst = binary.AppendUvarint(dst, ix.Generation.Term)
	dst = binary.AppendUvarint(dst, ix.Generation.Counter)

	dst = binary.AppendUvarint(dst, uint64(len(ix.Removed)))
	for i := range ix.Removed {
		r := &ix.Removed[i]
		dst = binary.AppendUvarint(dst, uint64(len(r.Prefix)))
		dst = append(dst, r.Prefix...)
		dst = binary.AppendUvarint(dst, r.Generation.Term)
		dst = binary.AppendUvarint(dst, r.Generation.Counter)
	}

	dst = binary.AppendUvarint(dst, uint64(len(ix.Epochs)))
	for i := range ix.Epochs {
		w := &ix.Epochs[i]
		dst = binary.AppendUvarint(dst, uint64(len(w.Writer)))
		dst = append(dst, w.Writer...)
		dst = binary.AppendUvarint(dst, w.Epoch)
		dst = binary.AppendUvarint(dst, w.Generation.Term)
		dst = binary.AppendUvarint(dst, w.Generation.Counter)
	}

	dst = binary.AppendUvarint(dst, uint64(len(ix.Wanted)))
	for i := range ix.Wanted {
		w := &ix.Wanted[i]
		dst = binary.AppendUvarint(dst, uint64(len(w.Prefix)))
		dst = append(dst, w.Prefix...)
		dst = appendInterval(dst, w.Blocks)
		dst = binary.AppendUvarint(dst, uint64(w.Level))
		dst = binary.AppendVarint(dst, w.MinTime)
		dst = binary.AppendVarint(dst, w.MaxTime)
		dst = binary.AppendUvarint(dst, w.Generation.Term)
		dst = binary.AppendUvarint(dst, w.Generation.Counter)
		dst = appendClaim(dst, w.Claim)
		dst = binary.AppendUvarint(dst, w.Term)
	}

	dst = binary.AppendUvarint(dst, ix.LostParts)
	dst = binary.AppendUvarint(dst, ix.AllocatedBlocks.Term)
	dst = binary.AppendUvarint(dst, ix.AllocatedBlocks.N)

	dst = binary.AppendUvarint(dst, uint64(len(ix.Catalog)))
	for _, c := range ix.Catalog {
		dst = appendInterval(dst, c.Blocks)
		dst = appendInterval(dst, c.Group)
	}
	if ver >= 9 {
		dst = appendSeriesRoots(dst, ix.SeriesRoots)
	}

	if ver >= 10 {
		dst = appendSeriesRoots(dst, ix.RetiredSeriesRoots)
	}
	if ver >= 12 {
		dst = appendMetricFeatures(dst, ix)
	}
	if ver >= 13 {
		dst = appendMetricSeriesRanges(dst, ix.MetricSeriesRanges, ver >= 14)
	}
	return dst
}

// ErrCorrupt is returned (wrapped) by [Decode] for malformed input.
var ErrCorrupt = errors.New("bucketindex: corrupt index")

// Decode parses the binary encoding produced by [Index.AppendBinary]. It is defensive
// against truncated/malformed input (it is fuzzed).
func Decode(data []byte) (*Index, error) {
	if len(data) < 3 || data[0] != magic0 || data[1] != magic1 {
		return nil, errors.Wrap(ErrCorrupt, "bad magic")
	}

	ver := data[2]
	if ver < 1 || ver > version {
		return nil, errors.Wrapf(ErrCorrupt, "unsupported version %d", ver)
	}

	entries, buf, err := decodeEntries(data[3:], ver)
	if err != nil {
		return nil, err
	}

	ix := &Index{Entries: entries, CompactMetricMetadata: ver == 11}

	// v2+ appends the flush-epoch watermark; v1 has none (it stays 0).
	if ver >= 2 {
		epoch, m := binary.Uvarint(buf)
		if m <= 0 {
			return nil, errors.Wrap(ErrCorrupt, "bad flushed epoch")
		}
		buf = buf[m:]

		ix.FlushedEpoch = epoch
	}

	// v3+ appends the commit generation; earlier versions leave it zero, which orders below
	// every generation a writer produces.
	if ver >= 3 {
		term, m := binary.Uvarint(buf)
		if m <= 0 {
			return nil, errors.Wrap(ErrCorrupt, "bad generation term")
		}
		buf = buf[m:]

		counter, m := binary.Uvarint(buf)
		if m <= 0 {
			return nil, errors.Wrap(ErrCorrupt, "bad generation counter")
		}

		buf = buf[m:]

		ix.Generation = Generation{Term: term, Counter: counter}

		removed, rest, err := decodeRemovals(buf)
		if err != nil {
			return nil, err
		}

		ix.Removed = removed
		buf = rest
	}

	// v4+ appends the named writers' watermarks; earlier versions carry only the anonymous slot.
	if ver >= 4 {
		epochs, rest, err := decodeWriterEpochs(buf)
		if err != nil {
			return nil, err
		}

		ix.Epochs = epochs
		buf = rest
	}

	// v5+ appends the outstanding repair obligations; earlier versions could not express one.
	if ver >= 5 {
		if err := decodeTail(ix, buf, ver); err != nil {
			return nil, err
		}
	}

	return ix, nil
}

// decodeTail parses the v5+ tail: the outstanding wants, the loss counter, and the v6+ allocation
// high-water mark (a term-0 number in v6, a [Block] since v7).
func decodeTail(ix *Index, buf []byte, ver uint8) error {
	wanted, rest, err := decodeWants(buf, ver)
	if err != nil {
		return err
	}

	ix.Wanted = wanted

	lost, rest, ok := readUvarint(rest)
	if !ok {
		return errors.Wrap(ErrCorrupt, "bad lost part count")
	}

	ix.LostParts = lost

	// v6+ appends the allocation high-water mark; a v5 index has none, and [Index.NextBlock]
	// falls back to the live set exactly as v5 did until the first v6 commit seeds it.
	if ver < 6 {
		return nil
	}

	if ver >= 7 {
		if ix.AllocatedBlocks.Term, rest, ok = readUvarint(rest); !ok {
			return errors.Wrap(ErrCorrupt, "bad allocated term")
		}
	}

	if ix.AllocatedBlocks.N, rest, ok = readUvarint(rest); !ok {
		return errors.Wrap(ErrCorrupt, "bad allocated blocks")
	}

	if ver < 8 {
		return nil
	}

	if ix.Catalog, rest, ok = readCatalog(rest); !ok {
		return errors.Wrap(ErrCorrupt, "bad lineage catalog")
	}
	if ver >= 9 {
		return decodeSeriesCatalogTail(ix, rest, ver)
	}

	return nil
}

// readCatalog parses the v8+ lineage catalog. It is canonical like everything else — every claim
// valid, strictly ascending in [MergeLineage]'s order — so encode∘decode stays the identity.
func readCatalog(buf []byte) ([]Claim, []byte, bool) {
	n, buf, ok := readUvarint(buf)
	if !ok || n > uint64(len(buf)) {
		return nil, nil, false
	}

	if n == 0 {
		return nil, buf, true
	}

	out := make([]Claim, 0, n)
	for range n {
		var c Claim

		if c.Blocks, buf, ok = readInterval(buf, version); !ok {
			return nil, nil, false
		}

		if c.Group, buf, ok = readInterval(buf, version); !ok || !c.Valid() {
			return nil, nil, false
		}

		out = append(out, c)
	}

	for i := 1; i < len(out); i++ {
		if compareClaims(out[i-1], out[i]) >= 0 {
			return nil, nil, false
		}
	}

	return out, buf, true
}

// decodeEntries parses the part list, bounding the count by what the buffer could hold as the
// removal and writer counts are.
func decodeEntries(buf []byte, ver uint8) ([]Entry, []byte, error) {
	n, m := binary.Uvarint(buf)
	if m <= 0 {
		return nil, nil, errors.Wrap(ErrCorrupt, "bad count")
	}
	buf = buf[m:]

	// Guard against a bogus count claiming more entries than the buffer could hold (each
	// entry is ≥ 3 bytes: a length, and two varint times).
	if n > uint64(len(buf)) {
		return nil, nil, errors.Wrap(ErrCorrupt, "count exceeds input")
	}

	if n == 0 {
		return nil, buf, nil // nil, not an empty slice, so encode∘decode is the identity
	}

	out := make([]Entry, 0, n)
	for range n {
		var (
			e  Entry
			ok bool
		)

		l, m := binary.Uvarint(buf)
		if m <= 0 || l > uint64(len(buf)-m) {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad prefix length")
		}
		buf = buf[m:]
		e.Prefix = string(buf[:l])
		buf = buf[l:]

		if e.MinTime, buf, ok = readVarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad min time")
		}
		if e.MaxTime, buf, ok = readVarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad max time")
		}

		// v5+ carries the block identity inline; earlier entries leave it unset, which takes part
		// in no containment (see [Interval.Valid]).
		if ver >= 5 {
			if buf, ok = decodeBlockIdentity(buf, ver, &e); !ok {
				return nil, nil, errors.Wrap(ErrCorrupt, "bad block identity")
			}
		}

		out = append(out, e)
	}

	return out, buf, nil
}

// entryFlagHole is bit 0 of an entry's flag word, [Entry.Hole], and entryFlagRollup bit 1, a layout
// following the entry (format v8). Every other bit is reserved, and [decodeBlockIdentity] rejects
// them: an unknown bit must never read as a data-bearing part.
const (
	entryFlagHole   = 1
	entryFlagRollup = 2
)

func entryFlags(e Entry) uint64 {
	var flags uint64
	if e.Hole {
		flags |= entryFlagHole
	}

	if e.Rollup != nil {
		flags |= entryFlagRollup
	}

	return flags
}

func decodeBlockIdentity(buf []byte, ver uint8, e *Entry) ([]byte, bool) {
	var ok bool
	if e.Blocks, buf, ok = readInterval(buf, ver); !ok {
		return nil, false
	}

	level, buf, ok := readUvarint(buf)
	if !ok || level > math.MaxUint32 {
		return nil, false
	}

	e.Level = uint32(level)

	flags, buf, ok := readUvarint(buf)
	known := uint64(entryFlagHole)
	if ver >= 8 {
		known |= entryFlagRollup
	}

	if !ok || flags&^known != 0 {
		return nil, false
	}

	e.Hole = flags&entryFlagHole != 0

	if ver >= 6 {
		if e.Claim, buf, ok = readClaim(buf, ver); !ok {
			return nil, false
		}
	}

	if ver >= 7 {
		if e.Term, buf, ok = readUvarint(buf); !ok {
			return nil, false
		}
	}

	if flags&entryFlagRollup != 0 {
		if e.Rollup, buf, ok = readRollup(buf); !ok {
			return nil, false
		}
	}

	return buf, true
}

// appendInterval writes a block set. An unset one costs a single zero byte. A set leads with its
// lowest block's number, which a valid set never has at 0, so the zero byte stays unambiguous. The
// upper bound's term is written as a delta, and the gap list only for a set that has one, so the
// ordinary contiguous part pays for its term once.
func appendInterval(dst []byte, iv Interval) []byte {
	if !iv.Valid() {
		return binary.AppendUvarint(dst, 0)
	}

	dst = binary.AppendUvarint(dst, iv.Min.N)
	dst = binary.AppendUvarint(dst, iv.Min.Term)
	dst = binary.AppendUvarint(dst, iv.Max.Term-iv.Min.Term)
	dst = binary.AppendUvarint(dst, iv.Max.N)
	dst = binary.AppendUvarint(dst, uint64(len(iv.Gaps)))

	for _, g := range iv.Gaps {
		dst = appendBlock(dst, g.Min)
		dst = appendBlock(dst, g.Max)
	}

	return dst
}

func appendBlock(dst []byte, b Block) []byte {
	dst = binary.AppendUvarint(dst, b.Term)

	return binary.AppendUvarint(dst, b.N)
}

func readBlock(buf []byte) (Block, []byte, bool) {
	var (
		b  Block
		ok bool
	)

	if b.Term, buf, ok = readUvarint(buf); !ok {
		return Block{}, nil, false
	}

	if b.N, buf, ok = readUvarint(buf); !ok {
		return Block{}, nil, false
	}

	return b, buf, true
}

// readInterval parses a block set. Blocks before v7 are term 0. A v5 encoding carries bounds only
// and is read as the contiguous set they describe — the meaning a hull had when it was written.
//
// A set that does not round-trip to its canonical form is rejected rather than normalized: two
// encodings of one set would break both equality and the encode∘decode identity, and a
// denormalized one is not something this package ever writes.
func readInterval(buf []byte, ver uint8) (Interval, []byte, bool) {
	var (
		iv Interval
		ok bool
	)

	if iv.Min.N, buf, ok = readUvarint(buf); !ok {
		return Interval{}, nil, false
	}

	if ver < 6 {
		if iv.Max.N, buf, ok = readUvarint(buf); !ok {
			return Interval{}, nil, false
		}

		// A hull that names no real set — inverted, or touching block 0 — is unset, as it would be
		// written back; keeping it verbatim would make decode∘encode differ from the identity.
		if !iv.Valid() {
			return Interval{}, buf, true
		}

		return iv, buf, true
	}

	if iv.Min.N == 0 {
		return Interval{}, buf, true
	}

	if ver >= 7 {
		var span uint64

		if iv.Min.Term, buf, ok = readUvarint(buf); !ok {
			return Interval{}, nil, false
		}

		if span, buf, ok = readUvarint(buf); !ok || span > math.MaxUint64-iv.Min.Term {
			return Interval{}, nil, false
		}

		iv.Max.Term = iv.Min.Term + span
	}

	if iv.Max.N, buf, ok = readUvarint(buf); !ok {
		return Interval{}, nil, false
	}

	n, buf, ok := readUvarint(buf)
	if !ok || n > uint64(len(buf)) {
		return Interval{}, nil, false
	}

	if n > 0 {
		iv.Gaps = make([]Gap, 0, n)
		for range n {
			var g Gap

			if buf, ok = readGap(buf, ver, &g); !ok {
				return Interval{}, nil, false
			}

			iv.Gaps = append(iv.Gaps, g)
		}
	}

	if !iv.Valid() {
		return Interval{}, nil, false
	}

	return iv, buf, true
}

func readGap(buf []byte, ver uint8, g *Gap) ([]byte, bool) {
	var ok bool

	if ver >= 7 {
		if g.Min, buf, ok = readBlock(buf); !ok {
			return nil, false
		}

		g.Max, buf, ok = readBlock(buf)

		return buf, ok
	}

	if g.Min.N, buf, ok = readUvarint(buf); !ok {
		return nil, false
	}

	g.Max.N, buf, ok = readUvarint(buf)

	return buf, ok
}

func appendClaim(dst []byte, c Claim) []byte {
	if !c.Valid() {
		return binary.AppendUvarint(dst, 0)
	}

	dst = binary.AppendUvarint(dst, 1)
	dst = appendInterval(dst, c.Blocks)

	return appendInterval(dst, c.Group)
}

func readClaim(buf []byte, ver uint8) (Claim, []byte, bool) {
	present, buf, ok := readUvarint(buf)
	if !ok || present > 1 {
		return Claim{}, nil, false
	}

	if present == 0 {
		return Claim{}, buf, true
	}

	var c Claim

	if c.Blocks, buf, ok = readInterval(buf, ver); !ok {
		return Claim{}, nil, false
	}

	if c.Group, buf, ok = readInterval(buf, ver); !ok {
		return Claim{}, nil, false
	}

	if !c.Valid() {
		return Claim{}, nil, false
	}

	return c, buf, true
}

// decodeWants parses the wanted list, bounding the count by what the buffer could hold as the
// entry and removal counts are.
func decodeWants(buf []byte, ver uint8) ([]Want, []byte, error) {
	n, m := binary.Uvarint(buf)
	if m <= 0 {
		return nil, nil, errors.Wrap(ErrCorrupt, "bad want count")
	}
	buf = buf[m:]

	if n > uint64(len(buf)) {
		return nil, nil, errors.Wrap(ErrCorrupt, "want count exceeds input")
	}

	if n == 0 {
		return nil, buf, nil // nil, not an empty slice, so encode∘decode is the identity
	}

	out := make([]Want, 0, n)
	for range n {
		var (
			w  Want
			ok bool
		)

		l, m := binary.Uvarint(buf)
		if m <= 0 || l > uint64(len(buf)-m) {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want prefix length")
		}
		buf = buf[m:]
		w.Prefix = string(buf[:l])
		buf = buf[l:]

		if w.Blocks, buf, ok = readInterval(buf, ver); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want blocks")
		}

		level, rest, lok := readUvarint(buf)
		if !lok || level > math.MaxUint32 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want level")
		}

		w.Level, buf = uint32(level), rest

		if w.MinTime, buf, ok = readVarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want min time")
		}
		if w.MaxTime, buf, ok = readVarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want max time")
		}
		if w.Generation.Term, buf, ok = readUvarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want term")
		}
		if w.Generation.Counter, buf, ok = readUvarint(buf); !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad want counter")
		}

		if ver >= 6 {
			if w.Claim, buf, ok = readClaim(buf, ver); !ok {
				return nil, nil, errors.Wrap(ErrCorrupt, "bad want claim")
			}
		}

		if ver >= 7 {
			if w.Term, buf, ok = readUvarint(buf); !ok {
				return nil, nil, errors.Wrap(ErrCorrupt, "bad want tenure")
			}
		}

		out = append(out, w)
	}

	return out, buf, nil
}

// decodeWriterEpochs parses the per-writer watermark slots, bounding the count by what the buffer
// could hold as the entry and removal counts are.
func decodeWriterEpochs(buf []byte) ([]WriterEpoch, []byte, error) {
	n, m := binary.Uvarint(buf)
	if m <= 0 {
		return nil, nil, errors.Wrap(ErrCorrupt, "bad writer count")
	}
	buf = buf[m:]

	if n > uint64(len(buf)) {
		return nil, nil, errors.Wrap(ErrCorrupt, "writer count exceeds input")
	}

	if n == 0 {
		return nil, buf, nil // nil, not an empty slice, so encode∘decode is the identity
	}

	out := make([]WriterEpoch, 0, n)
	for range n {
		var w WriterEpoch

		l, m := binary.Uvarint(buf)
		if m <= 0 || l > uint64(len(buf)-m) {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad writer length")
		}
		buf = buf[m:]
		w.Writer = string(buf[:l])
		buf = buf[l:]

		if w.Epoch, m = binary.Uvarint(buf); m <= 0 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad writer epoch")
		}
		buf = buf[m:]

		if w.Generation.Term, m = binary.Uvarint(buf); m <= 0 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad writer term")
		}
		buf = buf[m:]

		if w.Generation.Counter, m = binary.Uvarint(buf); m <= 0 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad writer counter")
		}
		buf = buf[m:]

		out = append(out, w)
	}

	return out, buf, nil
}

// decodeRemovals parses the tombstone list, defensively: the count is bounded by what the buffer
// could hold, as the entry count is.
func decodeRemovals(buf []byte) ([]Removal, []byte, error) {
	n, m := binary.Uvarint(buf)
	if m <= 0 {
		return nil, nil, errors.Wrap(ErrCorrupt, "bad removal count")
	}
	buf = buf[m:]

	if n > uint64(len(buf)) {
		return nil, nil, errors.Wrap(ErrCorrupt, "removal count exceeds input")
	}

	if n == 0 {
		return nil, buf, nil // nil, not an empty slice, so encode∘decode is the identity
	}

	out := make([]Removal, 0, n)
	for range n {
		var r Removal

		l, m := binary.Uvarint(buf)
		if m <= 0 || l > uint64(len(buf)-m) {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad removal prefix length")
		}
		buf = buf[m:]
		r.Prefix = string(buf[:l])
		buf = buf[l:]

		if r.Generation.Term, m = binary.Uvarint(buf); m <= 0 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad removal term")
		}
		buf = buf[m:]

		if r.Generation.Counter, m = binary.Uvarint(buf); m <= 0 {
			return nil, nil, errors.Wrap(ErrCorrupt, "bad removal counter")
		}
		buf = buf[m:]

		out = append(out, r)
	}

	return out, buf, nil
}

func readUvarint(buf []byte) (uint64, []byte, bool) {
	v, m := binary.Uvarint(buf)
	if m <= 0 {
		return 0, buf, false
	}

	return v, buf[m:], true
}

func readVarint(buf []byte) (int64, []byte, bool) {
	v, m := binary.Varint(buf)
	if m <= 0 {
		return 0, buf, false
	}

	return v, buf[m:], true
}

// Load reads the index stored under key from b. A missing object is reported as an empty
// index (the read path starts before any flush has written one). Use [LoadVersioned] when the
// index will be written back: a commit needs the version it was read at.
func Load(ctx context.Context, b backend.Backend, key string) (*Index, error) {
	// Uncached, like [LoadVersioned]: the index is rewritten as parts come and go, and over a
	// shared store by writers this process cannot see. A resident copy proves only what this
	// process last read, and serving one here would hide a peer's commit behind a stale part set.
	data, err := backend.ReadUncached(ctx, b, key)
	if err != nil {
		if errors.Is(err, backend.ErrNotExist) {
			return &Index{}, nil
		}

		return nil, errors.Wrapf(err, "read index %q", key)
	}

	ix, err := Decode(data)
	if err != nil {
		return nil, errors.Wrapf(err, "decode index %q", key)
	}

	return ix, nil
}

// LoadVersioned reads the index and the backend version it was read at — the token
// [Index.Save] commits against. A missing object yields an empty index at
// [backend.VersionAbsent], which is the version a first commit expects.
func LoadVersioned(ctx context.Context, b backend.Backend, key string) (*Index, backend.Version, error) {
	data, version, err := b.ReadVersioned(ctx, key)
	if err != nil {
		return nil, backend.VersionAbsent, errors.Wrapf(err, "read index %q", key)
	}

	if version == backend.VersionAbsent {
		return &Index{}, backend.VersionAbsent, nil
	}

	ix, err := Decode(data)
	if err != nil {
		return nil, backend.VersionAbsent, errors.Wrapf(err, "decode index %q", key)
	}

	return ix, version, nil
}

// ErrConflict is returned (wrapped) by [Index.Save] when the stored index is no longer the one
// the committer read: another writer committed in between, and this commit did not land.
//
// It is an error *here*, unlike at the backend seam where a lost race is a plain false, because
// the caller of a commit has a part in the store that nothing yet references. Anything short of
// an error would let a flush report success while its entry was dropped — the failure #392 is
// about. The caller reloads and retries; only exhausting its retries is a real failure.
var ErrConflict = errors.New("bucketindex: index changed since it was loaded")

// ErrFenced is returned (wrapped) by a writer that refuses to commit because its last index load
// failed: its view of the index is not the stored one, so a commit from it could drop entries it
// never opened. The fence lifts when a later load succeeds.
var ErrFenced = errors.New("bucketindex: commit fenced by a failed index load")

// Save commits the index under key, replacing the version the caller loaded and nothing else.
// It returns the version the committed index now has, which the committer holds for its next
// commit without re-reading the object. Pass [backend.VersionAbsent] as expected to commit an
// index into a prefix that has none yet.
//
// A commit that loses the race wraps [ErrConflict] and has written nothing: reload with
// [LoadVersioned], rebuild on top of what is there, and try again.
func (ix *Index) Save(
	ctx context.Context, b backend.Backend, key string, expected backend.Version,
) (backend.Version, error) {
	if err := validateSeriesCatalog(ix); err != nil {
		return backend.VersionAbsent, err
	}
	version, ok, err := b.CompareAndSwap(ctx, key, expected, ix.AppendBinary(nil))
	if err != nil {
		return backend.VersionAbsent, errors.Wrapf(err, "commit index %q", key)
	}

	if !ok {
		return backend.VersionAbsent, errors.Wrapf(ErrConflict, "commit index %q", key)
	}

	return version, nil
}
