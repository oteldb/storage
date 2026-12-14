package engine

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/partid"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

// flushColumns is the head's buffered samples laid out as the flat part columns, one row per
// sample, sorted by (series, ts). sf carries the lossy-sampling weights and is nil when every
// weight is 1 (the unsampled common case), in which case no sf column is written — the part keeps
// its original three-column layout.
type flushColumns struct {
	series []chunk.U128
	ts     []int64
	value  []float64
	sf     []float64
	// covered is each row's newest source timestamp when a rollup made it differ from ts: the
	// watermark a replica trims its head through. nil ⇒ ts.
	covered []int64
}

// partRowBytes is the approximate uncompressed bytes a metric part row occupies (series int128 +
// ts int64 + value float64). It bounds a part's row count against [Config.MaxPartBytes]; it ignores
// compression (so the cap is conservative — real parts are smaller) and the optional sf column.
const partRowBytes = 32

// maxRowsPerPart converts a byte cap into a row cap (0 ⇒ unlimited). At least one row per part, so a
// cap smaller than a single row still makes progress.
func maxRowsPerPart(maxBytes int64) int {
	if maxBytes <= 0 {
		return 0
	}

	if r := int(maxBytes / partRowBytes); r >= 1 {
		return r
	}

	return 1
}

// chunkRanges splits n rows into [lo, hi) ranges of at most maxRows each (maxRows ≤ 0 ⇒ a single
// full-width range). Splitting at arbitrary row boundaries is safe: parts are independent and a
// series spanning two parts is merged back by the read seam.
func chunkRanges(n, maxRows int) [][2]int {
	if maxRows <= 0 || n <= maxRows {
		return [][2]int{{0, n}}
	}

	out := make([][2]int, 0, (n+maxRows-1)/maxRows)
	for lo := 0; lo < n; lo += maxRows {
		out = append(out, [2]int{lo, min(lo+maxRows, n)})
	}

	return out
}

// slice returns a view of rows [a, b) of the columns (sharing the backing arrays; read-only use).
func (c *flushColumns) slice(a, b int) *flushColumns {
	out := &flushColumns{series: c.series[a:b], ts: c.ts[a:b], value: c.value[a:b]}
	if c.sf != nil {
		out.sf = c.sf[a:b]
	}

	if c.covered != nil {
		out.covered = c.covered[a:b]
	}

	return out
}

// noteCovered records the newest source timestamp of the row appendRow just added, materializing
// the covered column lazily the first time it differs from ts.
func (c *flushColumns) noteCovered(covered int64) {
	n := len(c.ts)

	switch {
	case c.covered != nil:
		c.covered = append(c.covered, covered)
	case covered != c.ts[n-1]:
		c.covered = append(slices.Clone(c.ts[:n-1]), covered)
	}
}

// appendRow appends one (series, ts, value, sf) row, materializing the sf column lazily the first
// time a non-unit weight appears (backfilling 1 for the rows already collected).
func (c *flushColumns) appendRow(u chunk.U128, ts int64, value, sf float64) {
	c.series = append(c.series, u)
	c.ts = append(c.ts, ts)
	c.value = append(c.value, value)

	switch {
	case c.sf != nil:
		c.sf = append(c.sf, sf)
	case sf != 1:
		c.sf = make([]float64, len(c.ts)-1, len(c.ts))
		for i := range c.sf {
			c.sf[i] = 1
		}

		c.sf = append(c.sf, sf)
	}
}

// buildFlushColumns lays the detached sample buffers out as part columns sorted by (series, ts),
// returning nil if no series has a sample. It reads the (now immutable) detached buffers off the
// engine lock.
func buildFlushColumns(samples map[signal.SeriesID]*sampleBuf) *flushColumns {
	ids := make([]signal.SeriesID, 0, len(samples))
	var rows int
	weighted := false
	for id, buf := range samples {
		if len(buf.ts) > 0 {
			ids = append(ids, id)
			rows += len(buf.ts)
			weighted = weighted || slices.ContainsFunc(buf.weights(), func(w float64) bool { return w != 1 })
		}
	}

	if len(ids) == 0 {
		return nil
	}

	slices.SortFunc(ids, func(a, b signal.SeriesID) int { return a.Compare(b) })

	cols := &flushColumns{
		series: make([]chunk.U128, rows),
		ts:     make([]int64, rows),
		value:  make([]float64, rows),
	}
	if weighted {
		cols.sf = make([]float64, rows)
	}

	offset := 0
	for _, id := range ids {
		buf := samples[id]

		ts, values, sf := buf.ts, buf.values, buf.weights()
		if !ascendingInt64(ts) {
			ts, values, sf = sortedWindow(buf, minInt64, maxInt64, nil)
		}
		u := idToU128(id)
		end := offset + len(ts)

		for i := offset; i < end; i++ {
			cols.series[i] = u
		}
		copy(cols.ts[offset:end], ts)
		copy(cols.value[offset:end], values)
		if weighted {
			if sf != nil {
				copy(cols.sf[offset:end], sf)
			} else {
				for i := offset; i < end; i++ {
					cols.sf[i] = 1
				}
			}
		}
		offset = end
	}

	return cols
}

const (
	minInt64 = int64(-1 << 63)
	maxInt64 = int64(1<<63 - 1)
)

// writePart writes cols as a metric part under prefix via [block.PartWriter]. comp selects the block
// compression: the zero profile is codec-only framing (what a hot flush writes), and a merge passes
// the ladder/cold profile [mergeProfile] picked for the part. precisionBits in 1..63 encodes the
// value column lossily (age-tiered precision, set by the merge engine for cold data); 0 keeps it
// lossless.
func writePart(
	ctx context.Context, b backend.Backend, prefix string, cols *flushColumns, idents identitySet,
	comp compressProfile, precisionBits uint8, writeStats bool, blockRows int, tsCodec chunk.Codec,
	rollup *block.Rollup,
) error {
	if blockRows <= 0 {
		blockRows = DefaultMetricBlockRows
	}

	// Block the ts/value/sf columns at blockRows so the engine can decode only the blocks a query
	// touches; the block size also drives the marks granules (WithGranuleSize). The series id column
	// (RLE) is not blocked — it is read whole when the part is opened to build the row-range index.
	opts := partOptions(blockRows, comp, rollup)
	w := block.NewPartWriter(opts...)
	if err := w.AddColumn(block.Column{Name: colSeries, Kind: block.KindInt128, Int128: cols.series}); err != nil {
		return err
	}

	if err := w.AddColumn(block.Column{Name: colTs, Kind: block.KindInt64, Codec: tsCodec, Int64: cols.ts, Block: true}); err != nil {
		return err
	}

	// AutoCodec lets the part writer pick the denser float codec per part: an integer-valued or
	// low-precision value column (e.g. a counter) takes the scaled-decimal path, a high-entropy
	// one keeps Gorilla. precisionBits > 0 additionally allows a lossy (age-tiered) decimal
	// encoding for cold data, traded against lossless Gorilla so it is never worse.
	if err := w.AddColumn(block.Column{
		Name: colValue, Kind: block.KindFloat64, Float64: cols.value,
		AutoCodec: true, FloatPrecisionBits: precisionBits, Block: true,
	}); err != nil {
		return err
	}

	// The scale-factor column is additive: it is written only when sampling actually occurred, so
	// an unsampled part keeps its original three-column layout (and a reader defaults a missing sf
	// column to weight 1). A constant column (e.g. a whole part sampled at one factor) collapses to
	// a single manifest value with no data object.
	if cols.sf != nil {
		if err := w.AddColumn(block.Column{Name: colSF, Kind: block.KindFloat64, Float64: cols.sf, Block: true}); err != nil {
			return err
		}
	}

	if err := block.WritePart(ctx, b, prefix, w); err != nil {
		return errors.Wrapf(err, "write part %q", prefix)
	}

	// Series-index sidecar: the sorted (id, run-start) entries in a binary-searchable fixed-width
	// layout, so opening the part needs neither the series-column read nor a resident per-series
	// index (see sidx.go). Written after the manifest commit — a crash in between leaves a valid
	// part that openPart handles via the resident fallback.
	if err := backend.WriteDeferred(ctx, b, sidxKey(prefix), encodeSeriesIndex(cols.series)); err != nil {
		return errors.Wrapf(err, "write series-index sidecar %q", prefix)
	}

	// Identity object: the identities of this part's series, so the part carries what names its own
	// rows (see partidentity.go). Written before the part is committed to the bucket index, which is
	// what makes it visible — a readable part always has its identities.
	if err := writeIdentity(ctx, b, prefix, idents.entriesFor(cols.series)); err != nil {
		return err
	}

	// Watermark sidecar: the newest timestamp per series, so a replica refresh trims its head
	// against this part without decoding the timestamp column (see part.seriesWatermarks).
	if err := backend.WriteDeferred(ctx, b, watermark.Key(prefix), watermark.Encode(nil, computeWatermarks(cols))); err != nil {
		return errors.Wrapf(err, "write watermark sidecar %q", prefix)
	}

	// Aggregate-pushdown sidecar: per-series count/sum/min/max over the value column, so a query
	// whose range fully covers this part answers from it without decoding the column. Opt-in (it
	// costs a little storage per series) and written only for an unsampled part (raw values); a
	// sampled part falls back to the weighted decode path.
	if writeStats && cols.sf == nil {
		ids, stats := computeSeriesStats(cols)
		if err := backend.WriteDeferred(ctx, b, statsKey(prefix), encodeSeriesStats(ids, stats)); err != nil {
			return errors.Wrapf(err, "write stats sidecar %q", prefix)
		}
	}

	if err := backend.SyncPrefix(ctx, b, prefix); err != nil {
		return errors.Wrapf(err, "sync part %q", prefix)
	}

	return nil
}

// computeWatermarks folds the (series, ts)-sorted flush columns into one newest covered timestamp
// per series, in the order series first appear — which, given the sort, is each series' contiguous
// run and so the ascending id order a part's series index enumerates.
func computeWatermarks(cols *flushColumns) []watermark.Entry {
	var out []watermark.Entry

	covered := cols.covered
	if covered == nil {
		covered = cols.ts
	}

	for i := range cols.series {
		if i == 0 || cols.series[i] != cols.series[i-1] {
			out = append(out, watermark.Entry{ID: u128ToID(cols.series[i]), Max: covered[i]})

			continue
		}

		last := &out[len(out)-1]
		last.Max = max(last.Max, covered[i])
	}

	return out
}

// statsKey is the backend key of a part's aggregate-pushdown sidecar (deleted with the part, since
// deletePart lists and removes everything under the prefix).
func statsKey(prefix string) string { return prefix + "/stats" }

// newPartPrefix mints the backend key prefix of a new part: the engine prefix plus a globally unique
// part id ([partid.New]). The id is minted, never derived from what this node holds, so two engines
// over one prefix — an ownership handoff, a restore from a stale index, a rejoin after a lease loss —
// cannot name different content with the same key and overwrite each other's objects.
//
// It also keeps part prefixes append-only: an attempt that fails after writing some of its objects
// burns its prefix instead of leaving it for the retry. Reuse would be unsound — the retry overwrites
// only the objects it itself produces, so a part whose object set differs from the failed attempt's
// (a different column framing, or no aggregate-stats sidecar) silently inherits the leftovers. The
// orphaned objects are swept at open by [Engine.LoadParts]. Safe for concurrent use.
func (e *Engine) newPartPrefix() string {
	return e.cfg.Prefix + "/" + partid.New().String()
}
