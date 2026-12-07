package recordengine

import (
	"cmp"
	"context"
	"slices"

	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/index/symbols"
)

// PartStat is one flushed part's in-memory shape (no backend I/O, no decode): identity, time
// bounds, and the stream/row counts from the part's in-memory row-range index.
type PartStat struct {
	ID      string // the part's backend key prefix
	MinTime int64  // inclusive unix-ns bounds of the part's records
	MaxTime int64
	Series  int   // distinct streams in the part (len of its row-range index)
	Rows    int64 // total records (sum of the per-stream row spans)
	// SizeBytes is the decoded footprint from the manifest, or zero for legacy parts.
	SizeBytes int64
	// DiskBytes is the stored column size used by merge selection and sealing.
	DiskBytes int64
}

// LogicalBytes is the part's uncompressed size for a compression ratio: [PartStat.SizeBytes] when
// the manifest recorded it, and otherwise the same per-row estimate the engine falls back to
// internally, so a store still holding pre-manifest parts reports an approximate ratio rather than
// none at all.
func (p PartStat) LogicalBytes() int64 {
	if p.SizeBytes > 0 {
		return p.SizeBytes
	}

	return p.Rows * legacyRecordRowBytes
}

// PartDetailStat augments [PartStat] with fields that need a backend read: the on-backend byte size
// (summed over the part's objects) and the column/codec layout and chunk count from the manifest
// (cached on the open part, so only Bytes incurs additional I/O).
type PartDetailStat struct {
	PartStat

	Bytes   int64        // sum of the part's backend object sizes
	Chunks  int          // sparse-index granules: ceil(RowCount / GranuleSize)
	Columns []ColumnStat // per-column physical layout
	// OtherBytes is every non-column object's size, keyed by its name under the part prefix
	// (manifest, marks, and the engine's own indexes). With the columns' Bytes it sums to Bytes.
	OtherBytes map[string]int64
}

// ColumnStat is one part column's physical description (from the manifest).
type ColumnStat struct {
	Name     string
	Kind     string // physical type: int64 / float64 / bytes / int128
	Codec    string // value codec
	Compress string // block-compression algorithm
	Level    int    // block-compression level (0 ⇒ algorithm default or uncompressed)
	Bytes    int64  // size of the column's object; 0 for a constant-collapsed column, which has none
}

// CardinalityStat summarizes the engine's label cardinality (the head's index spans head ∪ flushed
// streams). TotalSeries and SymbolCount are exact; Top is the highest-cardinality label names.
type CardinalityStat struct {
	TotalSeries        int64 // distinct streams
	DistinctLabelNames int
	SymbolCount        int
	Top                []LabelCard // sorted by Series desc, then Name; truncated to the requested top-N
}

// LabelCard is one label name's cardinality: how many streams carry it and how many distinct values
// it takes across them.
type LabelCard struct {
	Name           string
	Series         int64
	DistinctValues int
}

// rows returns the part's total record count (its stream ranges partition [0, rows)).
func (p *part) rows() int64 {
	var n int64
	for _, sr := range p.ranges {
		n += int64(sr.end - sr.start)
	}

	return n
}

// sizeBytes is the stored column size used by merge selection and sealing.
func (p *part) sizeBytes() int64 { return max(p.diskBytes, 1) }

// decodedBytes is the logical footprint, with a compatibility estimate for old manifests.
func (p *part) decodedBytes() int64 {
	if p.rawBytes > 0 {
		return p.rawBytes
	}
	return p.rows() * legacyRecordRowBytes
}

// Parts returns an in-memory snapshot of the parts the engine can serve — its own, plus the ones it
// adopted from a rival writer's index — under a read lock, with no backend I/O and no decode, so it
// is safe to poll. It is the servable set rather than this writer's own, because that is what a
// read answers from and what the completeness accounting has to measure. For byte sizes, codecs, and
// chunk counts, use [Engine.PartsDetailed].
func (e *Engine) Parts() []PartStat {
	e.mu.RLock()
	defer e.mu.RUnlock()

	readable := e.readablePartsLocked()

	out := make([]PartStat, 0, len(readable))
	for _, p := range readable {
		out = append(out, PartStat{
			ID: p.prefix, MinTime: p.minTime, MaxTime: p.maxTime,
			Series: len(p.ranges), Rows: p.rows(), SizeBytes: p.rawBytes, DiskBytes: p.diskBytes,
		})
	}

	return out
}

// PartsDetailed augments [Engine.Parts] with each part's on-backend byte size, column/codec layout,
// and chunk (granule) count. It reads object sizes from the backend, so unlike Parts it is not
// hot-path-free — call it for a drill-down view, not a high-frequency poll. Each part is ref-held
// for the duration so a concurrent merge cannot reclaim its objects mid-read.
func (e *Engine) PartsDetailed(ctx context.Context) ([]PartDetailStat, error) {
	parts := e.pinReadablePartsForInspect()
	be := e.cfg.Backend

	defer func() {
		for _, p := range parts {
			p.release()
		}
	}()

	out := make([]PartDetailStat, 0, len(parts))
	for _, p := range parts {
		man := p.reader.Manifest()

		sizes, err := block.PartObjectSizes(ctx, be, p.prefix)
		if err != nil {
			return nil, err
		}

		cols := make([]ColumnStat, 0, len(man.Columns))
		for i := range man.Columns {
			c := &man.Columns[i]
			cols = append(cols, ColumnStat{
				Name: c.Name, Kind: c.Kind.String(), Codec: c.Codec.String(), Compress: c.Compress.String(),
				Level: int(c.Level), Bytes: sizes.Columns[i],
			})
		}

		out = append(out, PartDetailStat{
			PartStat: PartStat{
				ID: p.prefix, MinTime: p.minTime, MaxTime: p.maxTime,
				Series: len(p.ranges), Rows: p.rows(), SizeBytes: p.rawBytes, DiskBytes: p.diskBytes,
			},
			Bytes:      sizes.Total,
			Chunks:     granuleCount(man.RowCount, man.GranuleSize),
			Columns:    cols,
			OtherBytes: sizes.Other,
		})
	}

	return out, nil
}

// StoredParts returns the byte-retention inputs for readable parts, reusing the
// measured size of each part's objects while its storage revision is current.
func (e *Engine) StoredParts(ctx context.Context, revision uint64) ([]block.StoredPart, error) {
	parts := e.pinReadablePartsForInspect()
	defer func() {
		for _, p := range parts {
			p.release()
		}
	}()
	out := make([]block.StoredPart, 0, len(parts))
	for _, p := range parts {
		n, err := p.reader.StoredBytes(ctx, revision)
		if err != nil {
			return nil, err
		}
		out = append(out, block.StoredPart{MaxTime: p.maxTime, Bytes: n})
	}
	return out, nil
}

func (e *Engine) pinReadablePartsForInspect() []*part {
	e.mu.RLock()
	defer e.mu.RUnlock()
	parts := slices.Clone(e.readablePartsLocked())
	for _, p := range parts {
		p.acquire()
	}
	return parts
}

// granuleCount returns the number of sparse-index granules for a part of rowCount rows at
// granuleSize rows each (ceiling division), guarding a zero/absent granule size.
func granuleCount(rowCount, granuleSize int) int {
	if rowCount <= 0 {
		return 0
	}

	if granuleSize <= 0 {
		return 1
	}

	return (rowCount + granuleSize - 1) / granuleSize
}

// MergeRunning reports whether a merge/compaction is currently executing on this engine (an
// in-memory liveness flag for introspection).
func (e *Engine) MergeRunning() bool { return e.mergeRunning.Load() > 0 }

// MergeBacklog returns the parts a merge may still take — the flushed parts less the sealed ones,
// which no merge reconsiders. It is [MergeShape.Backlog]; use [Engine.MergeShape] for the rest of
// the selector's inputs.
func (e *Engine) MergeBacklog() int { return e.MergeShape().Backlog }

// WALState returns the WAL segments on disk, the bytes they hold, and the active flush
// epoch. ok is false when the engine has no WAL (ephemeral). It takes a read lock, excluding
// concurrent appends (which hold the write lock).
func (e *Engine) WALState() (segments int, bytes int64, epoch uint64, ok bool) {
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()

	if e.cfg.WAL == nil {
		return 0, 0, 0, false
	}

	return e.cfg.WAL.Segments(), e.cfg.WAL.Bytes(), e.cfg.WAL.Epoch(), true
}

// Cardinality summarizes the engine's label cardinality from the head's inverted index (which spans
// every stream ever seen, flushed or not). topN bounds the returned Top slice (≤0 returns all label
// names). It takes a read lock and does no backend I/O.
func (e *Engine) Cardinality(topN int) CardinalityStat {
	e.mu.RLock()
	defer e.mu.RUnlock()

	cs := CardinalityStat{
		TotalSeries: int64(e.head.series.Len()),
		SymbolCount: e.head.sym.Len(),
	}

	e.head.post.ForEachName(func(nameID uint32, distinctValues, totalSeries int) {
		name := ""
		if b, ok := e.head.sym.Get(symbols.ID(nameID)); ok {
			name = string(b)
		}

		cs.Top = append(cs.Top, LabelCard{Name: name, Series: int64(totalSeries), DistinctValues: distinctValues})
	})

	cs.DistinctLabelNames = len(cs.Top)

	slices.SortFunc(cs.Top, func(a, b LabelCard) int {
		if a.Series != b.Series {
			return cmp.Compare(b.Series, a.Series)
		}

		return cmp.Compare(a.Name, b.Name)
	})

	if topN > 0 && len(cs.Top) > topN {
		cs.Top = cs.Top[:topN]
	}

	return cs
}
