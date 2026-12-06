package engine

import (
	"context"
	"slices"
	"sort"

	"github.com/oteldb/storage/block"
)

// PartStat is one flushed part's in-memory shape (no backend I/O, no decode): identity, time
// bounds, and the series/row counts derivable from the part's in-memory row-range index.
type PartStat struct {
	ID      string // the part's backend key prefix
	MinTime int64  // inclusive unix-ns bounds of the part's samples
	MaxTime int64
	Series  int   // distinct series in the part (len of its row-range index)
	Rows    int64 // total samples (sum of the per-series row spans)
	// SizeBytes is the part's recorded on-disk size — what the merge cap compares against, and so
	// what explains why a part is or is not sealed. It needs no I/O and counts the column and marks
	// objects only; [PartDetailStat.Bytes] measures every object at the cost of a backend read.
	SizeBytes int64
}

// PartDetailStat augments [PartStat] with fields that need a backend read: the on-backend byte size
// (summed over the part's objects) and the column/codec layout and chunk count from the manifest
// (the manifest is already cached on the open part, so only Bytes incurs additional I/O).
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

// CardinalityStat combines the global series count with resident label-index cardinality.
// IndexScope identifies which series contribute to label and symbol counts.
type CardinalityStat struct {
	// IndexScope describes DistinctLabelNames, SymbolCount and Top. TotalSeries is global.
	// It is resident_head with DiskSeries, otherwise resident_all_series.
	IndexScope  string
	TotalSeries int64
	// TotalSeriesComplete is false while historical parts are unavailable or the last recount failed.
	TotalSeriesComplete bool
	DistinctLabelNames  int
	SymbolCount         int
	Top                 []LabelCard // sorted by Series desc, then Name; truncated to the requested top-N
}

// LabelCard is one label name's cardinality: how many series carry it and how many distinct values
// it takes across them.
type LabelCard struct {
	Name           string
	Series         int64
	DistinctValues int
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
			Series: p.index.seriesCount(), Rows: int64(p.rows()),
			SizeBytes: p.diskBytes,
		})
	}

	return out
}

// PartsDetailed augments [Engine.Parts] with each part's on-backend byte size, column/codec layout,
// and chunk (granule) count. It reads from the backend (object sizes), so unlike Parts it is not
// hot-path-free — call it for a drill-down view, not a high-frequency poll. Each part is ref-held
// for the duration so a concurrent merge cannot reclaim its objects mid-read.
func (e *Engine) PartsDetailed(ctx context.Context) ([]PartDetailStat, error) {
	parts := e.pinReadablePartsForInspect()

	defer func() {
		for _, p := range parts {
			p.release()
		}
	}()

	out := make([]PartDetailStat, 0, len(parts))
	for _, p := range parts {
		man := p.reader.Manifest()

		sizes, err := block.PartObjectSizes(ctx, p.be, p.prefix)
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
				Series: p.index.seriesCount(), Rows: int64(p.rows()),
				SizeBytes: p.diskBytes,
			},
			Bytes:      sizes.Total,
			Chunks:     partGranuleCount(man),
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
func (e *Engine) MergeRunning() bool { return e.mergeRunning.Load() }

// MergeBacklog returns the parts a merge may still take — the flushed parts less the sealed ones,
// which no merge will reconsider. It is [MergeShape.Backlog]; use [Engine.MergeShape] for the rest
// of the selector's inputs.
func (e *Engine) MergeBacklog() int { return e.MergeShape().Backlog }

// WALState returns the WAL segments on disk, the bytes they hold, and the active flush
// epoch. ok is false when the engine has no WAL. It joins writer ordering because
// WAL bookkeeping changes while ordinary readers are admitted.
func (e *Engine) WALState() (segments int, bytes int64, epoch uint64, ok bool) {
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()

	if e.cfg.WAL == nil {
		return 0, 0, 0, false
	}

	return e.cfg.WAL.Segments(), e.cfg.WAL.Bytes(), e.cfg.WAL.Epoch(), true
}

// Cardinality reports the global series count and resident label cardinality without backend I/O.
// topN bounds Top; a nonpositive value returns every resident indexed label name.
func (e *Engine) Cardinality(topN int) CardinalityStat {
	e.mu.RLock()
	for !e.head.indexSorted() {
		e.mu.RUnlock()
		e.mu.LockState()
		e.head.ensureIndexSorted()
		e.mu.UnlockState()
		e.mu.RLock()
	}
	defer e.mu.RUnlock()

	cs := CardinalityStat{
		TotalSeries:         e.diskSeriesCountLocked(),
		TotalSeriesComplete: e.diskSeriesCompleteLocked(),
		IndexScope:          "resident_all_series",
	}

	if e.cfg.DiskSeries {
		cs.IndexScope = "resident_head"
	}

	cs.SymbolCount, cs.Top = e.head.residentCardinality()

	cs.DistinctLabelNames = len(cs.Top)

	sort.Slice(cs.Top, func(i, j int) bool {
		if cs.Top[i].Series != cs.Top[j].Series {
			return cs.Top[i].Series > cs.Top[j].Series
		}

		return cs.Top[i].Name < cs.Top[j].Name
	})

	if topN > 0 && len(cs.Top) > topN {
		cs.Top = cs.Top[:topN]
	}

	return cs
}

func partGranuleCount(man block.Manifest) int {
	for i := range man.Columns {
		c := &man.Columns[i]
		if c.MaxBlockRows > 0 {
			return int(c.Sizing.NumGranules)
		}
	}
	return granuleCount(man.RowCount, man.GranuleSize)
}
