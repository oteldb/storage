package engine

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

const colSeriesIdx = 0

// partStreamWriter writes one output part of a merge a series at a time: a [block.StreamWriter] for
// the columns, plus the part's sidecars built from the same per-series calls, so they cost
// O(distinct series) rather than O(rows).
//
// Rows must arrive in the part's sort order; consecutive chunks of one series are coalesced.
type partStreamWriter struct {
	sidxRows      sidxRowLayout
	seriesBuilder *seriesindex.Builder
	postingMerge  *seriesindex.PostingMerge
	e             *Engine
	w             *block.StreamWriter
	prefix        string

	// Each run feeds the series index. A writer with a fallback column borrows its run list.
	runs                                []chunk.U128Run
	indexOnly                           bool
	indexCRC                            [4]byte
	manifestDigest                      [32]byte
	haveIndexCRC                        bool
	tsColumn, valueColumn, weightColumn int
	writtenReader                       *block.PartReader

	stats         []SeriesAgg
	lastStatsTime int64
	unsafeStats   bool

	// covered is aligned with the writer-owned runs.
	covered       []int64
	meta          *seriesMetadataSpool
	ordinal       *ordinalMetadata
	metaWorkspace int64
	metaCtx       context.Context //nolint:containedctx // Appends are scoped to the part writer.

	withSF       bool
	withStats    bool
	floatGroups  bool
	seriesChunks bool
	sparseLimit  int
	sparseRows   int
	sparseMin    int64
	sparseMax    int64
	// sampled decides both whether the weight column survives (OmitConstColumn) and whether the
	// aggregate sidecar is written — it holds raw values, so a sampled part must fall back to the
	// weighted decode path.
	sampled bool
	ones    []float64 // unit weights an unsampled series contributes to a declared weight column

	rows          int
	minT, maxT    int64
	haveTime      bool
	buffered      bool
	mergeFinish   *mergeFinishBudget
	mergeResident int64
	buildScratch  *block.StreamBuildScratch

	streamIdentities      bool
	sharedIdentitiesReady bool
	deferSharedBinding    bool
	reserveSeriesMetadata func(int64) error
	identityWriterBytes   int64
	sidecarWriterBytes    int64
	referencePlan         compactSidxPlan
}

// newPartStreamWriter starts an output part. comp and precisionBits are fixed for the whole part —
// chosen per merge, see mergeEncoding — because a streamed column cannot be re-encoded once the
// part is under way. withSF declares the weight column, dropped again at finish if every weight
// turned out to be 1. rollup is the downsampling layout the part records (nil: unknown).
//
// ctx spans the part, not just its construction: the writer hands each sealed compression frame to
// the backend as it is produced, so the part's size is bounded by the disk it lands on rather than
// by the memory this process can spare for it. A writer that will not reach finish must be released
// with abort.
func newPartStreamWriter(
	ctx context.Context, e *Engine, comp compressProfile, precisionBits uint8, withSF, withStats bool,
	rollup *block.Rollup, extra ...block.PartOption,
) (*partStreamWriter, error) {
	return newPartStreamWriterAt(ctx, e, "", comp, precisionBits, withSF, withStats, rollup, extra...)
}

func newPartStreamWriterAt(
	ctx context.Context, e *Engine, prefix string, comp compressProfile, precisionBits uint8, withSF, withStats bool,
	rollup *block.Rollup, extra ...block.PartOption,
) (*partStreamWriter, error) {
	return newPartStreamWriterMode(ctx, e, prefix, comp, precisionBits, withSF, withStats, rollup, false, extra...)
}

func newPartStreamWriterMode(
	ctx context.Context, e *Engine, prefix string, comp compressProfile, precisionBits uint8, withSF, withStats bool,
	rollup *block.Rollup, indexOnly bool, extra ...block.PartOption,
) (*partStreamWriter, error) {
	blockRows := e.cfg.MetricBlockRows
	if blockRows <= 0 {
		blockRows = DefaultMetricBlockRows
	}

	opts := append(partOptions(blockRows, comp, rollup), extra...)
	if indexOnly && e.uses64BitMetricIDs() {
		opts = append(opts, block.WithAssignedMetricIDs())
	} else if indexOnly {
		opts = append(opts, block.WithPrimarySeriesIndex())
	}
	if e.cfg.MetricSeriesChunks {
		opts = append(opts, block.WithIndependentGroups(), block.WithSharedRowGroups())
	}
	if prefix == "" {
		prefix = e.newPartPrefix()
	}
	w := block.NewStreamWriterTo(ctx, e.cfg.Backend, prefix, opts...)

	tsColumn := 0
	if !indexOnly {
		if err := w.AddColumn(block.Column{Name: colSeries, Kind: block.KindInt128}); err != nil {
			return nil, err
		}
		tsColumn++
	}

	tsCodec := e.tsCodec
	if e.cfg.MetricSeriesChunks {
		tsCodec = chunk.CodecAdaptiveTimestamps
	}
	if err := w.AddColumn(block.Column{
		Name: colTs, Kind: block.KindInt64, Codec: tsCodec, Block: true,
	}); err != nil {
		return nil, err
	}

	value := block.Column{Name: colValue, Kind: block.KindFloat64, AutoCodec: true, FloatPrecisionBits: precisionBits, Block: true}
	grouped := (e.cfg.MetricFloatGroups || e.cfg.MetricSeriesChunks) && (precisionBits == 0 || precisionBits >= 64)
	if grouped {
		value.Codec = chunk.CodecFloatGroups
		value.AutoCodec = false
		value.FloatPrecisionBits = 0
	}
	if err := w.AddColumn(value); err != nil {
		return nil, err
	}

	if withSF {
		if err := w.AddColumn(block.Column{Name: colSF, Kind: block.KindFloat64, Block: true}); err != nil {
			return nil, err
		}

		if err := w.OmitConstColumn(1); err != nil {
			return nil, err
		}
	}

	var identityBytes int64
	var streamIdentities bool
	if !e.cfg.SeparateSeries {
		var priced bool
		identityBytes, priced = backend.WriterMemory(e.cfg.Backend, identityKey(prefix))
		streamIdentities = priced && backend.StreamsWrites(e.cfg.Backend)
		if !streamIdentities {
			identityBytes = 0
		}
	}
	out := &partStreamWriter{
		e: e, w: w, prefix: prefix, withSF: withSF, withStats: withStats,
		indexOnly: indexOnly, tsColumn: tsColumn, valueColumn: tsColumn + 1, weightColumn: tsColumn + 2,
		buffered:         !backend.StreamsWrites(e.cfg.Backend),
		floatGroups:      grouped,
		seriesChunks:     e.cfg.MetricSeriesChunks,
		streamIdentities: streamIdentities, identityWriterBytes: identityBytes,
	}
	if out.seriesChunks {
		out.sparseLimit = min(sparseMetricChunkRows, blockRows)
	}
	out.prepareSeriesMetadata(ctx)
	return out, nil
}

func (p *partStreamWriter) prepareSeriesMetadata(ctx context.Context) {
	p.sidecarWriterBytes, _ = p.sidecarWorkspace()
	if !p.e.cfg.SeparateSeries {
		return
	}
	if p.sidecarWriterBytes == 0 {
		if p.bufferedOrdinalCoverage() {
			p.w.RequireScaledCoverage()
		}
		return
	}
	ordinal := p.e.uses64BitMetricIDs() || p.e.fixedHeadRotation() || p.e.cfg.SharedSeriesBackend || p.e.cfg.PrivateSeriesBackend
	if bytes, ok := p.ordinalWorkspace(); ok && ordinal {
		p.ordinal = &ordinalMetadata{}
		p.metaWorkspace, p.metaCtx = bytes, ctx
		if p.indexOnly {
			p.w.RequireScaledCoverage()
			p.metaWorkspace += watermark.PagedWriterScratch
		}
		return
	}
	if bytes, ok := backend.ReaderMemory(p.e.cfg.Backend, p.prefix+"/.series-meta"); ok {
		p.metaWorkspace, p.metaCtx = bytes+metadataSpoolBuffer+p.sidecarWriterBytes, ctx
	}
}

// appendSeries appends one series' samples; a nil sf means every weight is 1. covered is the newest
// timestamp the run covers, the watermark the replica refresh trims through; a rollup can cover past
// its newest sample.
func (p *partStreamWriter) appendSeries(id chunk.U128, ts []int64, values, sf []float64, covered int64) error {
	return p.appendNumericRun(id, ts, values, sf, covered, false)
}

func (p *partStreamWriter) appendNumericRun(id chunk.U128, ts []int64, values, sf []float64, covered int64, singleton bool) error {
	if len(ts) == 0 {
		return nil
	}
	sameSeries := len(p.runs) > 0 && p.runs[len(p.runs)-1].Value == id
	if !sameSeries {
		if err := p.nextSeriesMetadata(); err != nil {
			return err
		}
	}
	begin, err := p.beginNumericGroup(sameSeries, singleton && len(ts) == 1 && p.sparseLimit > 1, ts[0])
	if err != nil {
		return err
	}

	if err := p.appendIDRun(id, len(ts)); err != nil {
		return err
	}

	if err := p.w.AppendInt64(p.tsColumn, ts); err != nil {
		return err
	}

	var valueErr error
	if p.floatGroups {
		valueErr = p.w.AppendFloat64Group(p.valueColumn, values, begin)
	} else {
		valueErr = p.w.AppendFloat64(p.valueColumn, values)
	}
	if valueErr != nil {
		return valueErr
	}

	if p.withSF {
		if err := p.w.AppendFloat64(p.weightColumn, p.weights(sf, len(ts))); err != nil {
			return err
		}
	}

	if sameSeries {
		p.covered[len(p.covered)-1] = max(p.covered[len(p.covered)-1], covered)
	} else {
		p.covered = append(p.covered, covered)
		if p.withStats {
			p.stats = append(p.stats, SeriesAgg{})
		}
	}
	p.rows += len(ts)

	// Rows arrive series-major, so the part's bounds are the running extremes over every series
	// rather than the first and last row.
	lo, hi := ts[0], ts[len(ts)-1]
	if !p.haveTime {
		p.minT, p.maxT, p.haveTime = lo, hi, true
	} else {
		p.minT, p.maxT = min(p.minT, lo), max(p.maxT, hi)
	}

	if p.hasExactStats() {
		p.noteStatsTimes(sameSeries, ts[0], ts[len(ts)-1])
		agg := &p.stats[len(p.stats)-1]
		for i, v := range values {
			if i > 0 && ts[i] <= ts[i-1] {
				p.unsafeStats = true
				break
			}
			agg.addSample(v, 1)
		}
	}
	p.updateDiskSeriesMetadata()

	return nil
}

func (p *partStreamWriter) hasExactStats() bool {
	return p.withStats && !p.sampled && !p.unsafeStats
}

func (p *partStreamWriter) noteStatsTimes(sameSeries bool, first, last int64) {
	if sameSeries && first <= p.lastStatsTime {
		p.unsafeStats = true
	}
	p.lastStatsTime = last
}

func (p *partStreamWriter) encodedBytes() int64 { return p.w.EncodedBytes() }

func (p *partStreamWriter) appendIDRun(id chunk.U128, rows int) error {
	if !p.indexOnly {
		var err error
		p.runs, err = p.w.AppendU128RunView(colSeriesIdx, id, rows)
		return err
	}
	if n := len(p.runs); n > 0 && p.runs[n-1].Value == id {
		p.runs[n-1].Count += rows
	} else {
		p.runs = append(p.runs, chunk.U128Run{Value: id, Count: rows})
	}
	return nil
}

func (p *partStreamWriter) reserveSeries(n int) error {
	sidecars := n
	if p.ordinal != nil {
		sidecars = min(sidecars, 1)
	} else if p.metaWorkspace > 0 {
		sidecars = min(sidecars, seriesMetadataMemoryLimit)
	}
	p.covered = slices.Grow(p.covered, max(sidecars-len(p.covered), 0))
	if p.withStats {
		p.stats = slices.Grow(p.stats, max(sidecars-len(p.stats), 0))
	}
	if p.indexOnly {
		p.runs = slices.Grow(p.runs, max(n-len(p.runs), 0))
		return nil
	}
	if err := p.w.ReserveU128Runs(colSeriesIdx, n); err != nil {
		return err
	}
	var err error
	p.runs, err = p.w.U128Runs(colSeriesIdx)
	return err
}

// residentBytes is what the part holds in RAM: the block writer's buffers plus the sidecars this
// type accumulates, which are O(distinct series) rather than O(rows). Once the column frames stream
// out, the sidecars are what is left — and a merge of very short series can hold more of them per
// encoded byte than a merge of long ones, so they are the term worth sealing on.
func (p *partStreamWriter) residentBytes() int64 {
	const (
		aggBytes = 40 // SeriesAgg
	)

	total := p.w.ResidentBytes()
	if p.indexOnly {
		total += memsize.Slice(p.runs)
		total += int64(sidxPageCount(len(p.runs))) * sidxPageDirWidth
		if p.e.cfg.MetricSeriesReferences {
			total += int64(len(p.runs)) * compactSidxWriteBytes
		}
	}
	if p.seriesBuilder != nil {
		total += p.seriesBuilder.Bytes() + partIDBloomBytes(p.seriesBuilder.Count())
		if p.buffered {
			total += 3 * p.seriesBuilder.EncodedBound()
		}
	} else if p.e.cfg.SeparateSeries {
		total += partIDBloomBytes(len(p.runs))
	}
	total += int64(cap(p.stats)) * aggBytes
	total += int64(cap(p.covered))*8 + p.metaWorkspace
	if p.ordinal != nil {
		total += p.ordinal.covered.DirectoryBytes()
		if p.ordinal.stats != nil {
			total += memsize.Slice(p.ordinal.stats.checksums)
		}
	}
	total += int64(cap(p.ones)) * 8

	if p.buffered {
		total += 2 * p.w.EncodedBytes()
	}
	return total
}

// abort releases the part's in-flight column objects, so an abandoned merge leaves no half-written
// object behind. Idempotent, and a no-op once the part has been written.
func (p *partStreamWriter) abort() {
	p.w.Abort()
	p.dropSeriesMetadata(p.metaCtx)
}

// weights materializes the unit vector for an unsampled series, so a declared weight column stays
// aligned with the other columns.
func (p *partStreamWriter) weights(sf []float64, n int) []float64 {
	if len(sf) != n {
		if cap(p.ones) < n {
			p.ones = make([]float64, n)
			for i := range p.ones {
				p.ones[i] = 1
			}
		}

		return p.ones[:n]
	}

	for _, w := range sf {
		if w != 1 {
			p.sampled = true

			break
		}
	}

	return sf
}

// finish writes the part with its sidecars, opens it and stamps its time bounds — the streaming
// counterpart of [Engine.writeMergedPart]. At least one series must have been appended: an empty
// part would mean a burnt part id and an unreadable prefix.
func (p *partStreamWriter) finish(ctx context.Context) (*part, error) {
	if p.e.cfg.SeparateSeries {
		return p.finishWithIdentities(ctx, identitySnapshot{})
	}
	if p.e.cfg.DiskSeries && p.seriesBuilder != nil {
		return p.finishWithIdentities(ctx, identitySnapshot{})
	}
	if b := p.mergeFinish; b != nil {
		p.e.mu.RLock()
		view := p.e.head.series.View()
		p.e.mu.RUnlock()
		return p.finishWithIdentities(ctx, identitySnapshot{view: view, refs: b.refs})
	}
	return p.finishWithIdentities(ctx, p.identityEntries())
}

func (p *partStreamWriter) finishWithIdentities(ctx context.Context, identities identitySnapshot) (*part, error) {
	if p.rows == 0 {
		return nil, errors.New("engine: finishing a merge output part with no rows")
	}

	prefix := p.prefix
	defer p.dropSeriesMetadata(ctx)
	if err := p.ensureSharedIdentities(ctx, identities); err != nil {
		return nil, err
	}

	if err := p.planCompactSidx(ctx); err != nil {
		return nil, err
	}
	if p.referencePlan.refs != nil {
		defer p.referencePlan.release()
		p.w.RequireMetricReferences(len(p.referencePlan.bindings) > 1)
	} else if p.indexOnly && p.sidecarWriterBytes > 0 && !p.e.uses64BitMetricIDs() {
		p.sidxRows = planSidxRows(p.runs, p.rows)
		if p.sidxRows.enabled() {
			p.w.RequirePackedSeriesRows()
		}
	}
	if err := p.writeSamplePart(ctx); err != nil {
		return nil, errors.Wrapf(err, "write part %q", prefix)
	}
	defer func() {
		if p.writtenReader != nil {
			_ = p.writtenReader.Close()
			p.writtenReader = nil
		}
	}()

	if err := p.writeSeriesSidecars(ctx); err != nil {
		return nil, errors.Wrapf(err, "write series sidecars %q", prefix)
	}
	p.dropSeriesMetadata(ctx)

	if err := p.writeIdentity(ctx, identities); err != nil {
		return nil, err
	}
	if p.e.cfg.SeparateSeries {
		if err := p.writeSeriesReference(ctx); err != nil {
			return nil, err
		}
	} else if p.e.cfg.DiskSeries {
		if err := p.writeDiskSeries(ctx, identities); err != nil {
			return nil, err
		}
	}

	if err := backend.SyncPrefix(ctx, p.e.cfg.Backend, prefix); err != nil {
		return nil, errors.Wrapf(err, "sync part %q", prefix)
	}

	part, err := p.openSamplePart(ctx)
	if err != nil {
		return nil, err
	}
	if p.e.cfg.SeparateSeries && !p.deferSharedBinding {
		if err := p.e.attachSharedSeries(part); err != nil {
			part.closeReaders()
			return nil, err
		}
	}

	if err := p.seedOutputIDBloom(ctx, part); err != nil {
		part.closeReaders()
		return nil, err
	}
	part.minTime, part.maxTime = p.minT, p.maxT
	p.e.cacheWrittenMarks(part, p.w.Marks())

	return part, nil
}

// identityEntries resolves the part's identities in bounded lock sections. Caller holds flushMu.
func (p *partStreamWriter) identityEntries() identitySnapshot {
	out := identitySnapshot{refs: make([]uint32, 0, len(p.runs))}
	ids := func(yield func(signal.SeriesID) bool) {
		for _, r := range p.runs {
			if !yield(signal.SeriesID(r.Value)) {
				return
			}
		}
	}
	p.e.captureIdentities(ids, func(_ signal.SeriesID, view series.View, ref uint32) {
		out.view = view
		out.refs = append(out.refs, ref)
	})
	return out
}

func (p *partStreamWriter) ensureSharedIdentities(ctx context.Context, identities identitySnapshot) error {
	if !p.e.cfg.SeparateSeries || len(identities.refs) == 0 {
		return nil
	}
	if len(identities.refs) != len(p.runs) {
		return errors.New("engine: incomplete shared series identities")
	}
	for i, ref := range identities.refs {
		if identities.view.ID(int(ref)) != u128ToID(p.runs[i].Value) {
			return errors.New("engine: shared series identity mismatch")
		}
	}
	if p.sharedIdentitiesReady {
		return nil
	}
	return p.e.ensureSeriesIdentities(ctx, identities, descriptorWorkspace{reserve: p.reserveSeriesMetadata})
}
