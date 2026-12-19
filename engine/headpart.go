package engine

import (
	"context"
	"math"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const defaultFlushMemoryBytes = 64 << 20

type headRunEntry struct {
	buf        *sampleBuf
	ref        uint32
	ordered    bool
	columnRows uint8
	work       uint16
}

func (e headRunEntry) rows() int {
	if e.buf != nil {
		return len(e.buf.ts)
	}
	return int(e.columnRows)
}

type headPartBuilder struct {
	input                          *headBuildInput
	plan                           *headPartPlan
	fixedLimit, fixedIdentityBytes int64
	checkedPrivate, trackedPrivate int64
	ctx                            context.Context //nolint:containedctx // The builder and its streaming writes share one flush lifetime.
	e                              *Engine
	view                           series.View
	entries                        []headRunEntry

	identities   series.EncodingBudget
	encoded      int64
	materialized int64
	sorting      int64
	runRows      int64

	target, reserved      int64
	reservationFloor      int64
	release               func()
	writer                *partStreamWriter
	writerRows            int
	partRefs              []uint32
	parts                 []*part
	rows                  int
	orderWorkspace        int64
	buildScratch          block.StreamBuildScratch
	closedBloomBytes      int64
	sharedIdentitiesReady bool
	deferSharedBinding    bool
}

func (b *headPartBuilder) identitySnapshot(refs []uint32) identitySnapshot {
	entries := identitySnapshot{view: b.view, refs: refs}
	if b.input != nil {
		entries.proofs = b.input.proofs
	}
	return entries
}

func (e *Engine) flushMemoryBytes() int64 {
	if e.cfg.FlushMemoryBytes > 0 {
		return e.cfg.FlushMemoryBytes
	}
	return defaultFlushMemoryBytes
}

func (e *Engine) streamHead(ctx context.Context, samples map[signal.SeriesID]*sampleBuf, input ...*headBuildInput) ([]*part, int, error) {
	if e.cfg.FlushAdmission != nil && e.cfg.TryFlushAdmission != nil && backend.StreamsWrites(e.cfg.Backend) {
		parts, rows, err := e.streamHeadParallel(ctx, samples, input...)
		if !errors.Is(err, errHeadPlanUnavailable) && !errors.Is(err, errHeadJobBudget) {
			return parts, rows, err
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		reason := "plan"
		if errors.Is(err, errHeadJobBudget) {
			reason = "workspace"
		}
		e.cfg.Obs.Flush.BuildFallback(ctx, reason)
	}
	e.cfg.Obs.Flush.BuildPlan(ctx, 1, 0)
	return e.streamHeadSerial(ctx, samples, input...)
}

func (e *Engine) streamHeadSerial(
	ctx context.Context, samples map[signal.SeriesID]*sampleBuf, input ...*headBuildInput,
) ([]*part, int, error) {
	b := headPartBuilder{ctx: ctx, e: e, target: e.flushMemoryBytes()}
	if len(input) > 0 {
		b.input = input[0]
	}
	capacity := min(b.sampleSeriesCount(samples), max(1, int(b.target/1024)))
	buffers := buildbudget.Mul(int64(capacity), memsize.Of[headRunEntry]()+memsize.Of[uint32]())
	b.reservationFloor = b.target
	if backend.StreamsWrites(e.cfg.Backend) {
		b.reservationFloor = min(b.target, buildbudget.Add(b.baseBytes(), buffers))
	}
	if err := b.reservePhase(max(b.reservationFloor, buildbudget.Add(b.baseBytes(), buffers)), "initial"); err != nil {
		return nil, 0, err
	}
	// Entry buffers never grow: a full run seals before another entry is retained.
	b.entries = make([]headRunEntry, 0, capacity)
	b.partRefs = make([]uint32, 0, capacity)
	completed := false
	defer func() {
		if b.writer != nil {
			b.writer.abort()
		}
		if b.release != nil {
			b.release()
		}
		if !completed {
			closePartReaders(b.parts)
		}
	}()

	expected := b.expectedSampleRows(samples)
	if b.input != nil && b.input.following != nil {
		expected += int(b.input.following.head.bytes / SampleBytes)
	}
	reserveOrder := func(bytes int64) error {
		if needed := max(b.reservationFloor, buildbudget.Add(b.baseBytes(), bytes)); needed > b.reserved {
			return b.reservePhase(needed, "order")
		}
		return nil
	}
	order, err := e.prepareDetachedOrder(ctx, samples, reserveOrder, input...)
	if err != nil {
		return nil, 0, err
	}
	b.orderWorkspace, b.view = order.workspace, order.view
	if err := b.reserveHeadShape(ctx, samples, order); err != nil {
		return nil, 0, err
	}
	if err := walkIdentityOrder(ctx, order.view, order.runs, func(id signal.SeriesID, ref uint32) error {
		run := order.sampleRun(samples, ref)
		if run.rows() == 0 {
			return nil
		}
		return b.addRun(ref, run, b.followingRun(id).rows())
	}); err != nil {
		return nil, 0, err
	}
	if err := b.flushRun(); err != nil {
		return nil, 0, err
	}
	if b.rows != expected {
		return nil, 0, errors.Errorf("head has %d samples without identities", expected-b.rows)
	}
	if len(input) > 0 {
		input[0].retain(b.parts)
	}
	completed = true
	return b.parts, b.rows, nil
}

func (b *headPartBuilder) followingRun(id signal.SeriesID) headSampleRun {
	if b.input == nil || b.input.following == nil {
		return headSampleRun{}
	}
	return b.input.following.sampleRun(id)
}

func (b *headPartBuilder) sampleSeriesCount(samples map[signal.SeriesID]*sampleBuf) int {
	if samples == nil && b.input != nil {
		return b.input.seriesCount
	}
	return len(samples)
}

func (b *headPartBuilder) expectedSampleRows(samples map[signal.SeriesID]*sampleBuf) int {
	if samples == nil && b.input != nil && b.input.frozen != nil {
		return int(b.input.frozen.bytes / SampleBytes)
	}
	expected := 0
	for _, buf := range samples {
		expected += len(buf.ts)
	}
	return expected
}

func (b *headPartBuilder) baseBytes() int64 {
	blockRows := b.e.cfg.MetricBlockRows
	if blockRows <= 0 {
		blockRows = DefaultMetricBlockRows
	}
	n := buildbudget.Add(8<<20, buildbudget.Mul(int64(blockRows), 64))
	n = buildbudget.Add(n, b.orderWorkspace)
	n = buildbudget.Add(n, b.buildScratch.SizeBytes())
	if b.fixedLimit == 0 {
		n = buildbudget.Add(n, b.closedBloomBytes)
	}
	if b.writer != nil {
		n = buildbudget.Add(n, max(b.writer.identityWriterBytes, b.writer.sidecarWriterBytes)+b.writer.metaWorkspace)
	}
	if b.fixedLimit == 0 {
		n = buildbudget.Add(n, memsize.Slice(b.entries))
	}
	if b.fixedLimit == 0 {
		n = buildbudget.Add(n, buildbudget.Mul(memsize.Slice(b.parts), 2))
	}
	return buildbudget.Add(n, memsize.Slice(b.partRefs))
}

func (b *headPartBuilder) prepareWriter() error {
	if b.writer != nil {
		return nil
	}
	var prefix string
	if b.input != nil {
		id, ok := b.input.names.Next()
		if !ok {
			return errors.New("engine: pressure generation part ID space exhausted")
		}
		prefix = b.e.cfg.Prefix + "/" + id.String()
	}
	indexOnly := b.e.cfg.DiskSeries && b.e.cfg.SeparateSeries
	var err error
	b.writer, err = newPartStreamWriterMode(b.ctx, b.e, prefix, compressProfile{}, 0, true,
		b.e.cfg.AggregateStats, &block.Rollup{}, indexOnly)
	if err != nil {
		return err
	}
	b.writer.buildScratch = &b.buildScratch
	b.writer.sharedIdentitiesReady = b.sharedIdentitiesReady
	b.writer.deferSharedBinding = b.deferSharedBinding
	if err := b.writer.reserveSeries(len(b.entries)); err != nil {
		return err
	}
	b.writerRows = b.partRows()
	return nil
}

func (b *headPartBuilder) partRows() int {
	rows := maxRowsPerPart(b.e.cfg.MaxPartBytes)
	if b.e.cfg.DiskSeries && b.e.cfg.SeparateSeries {
		// The required series index uses 32-bit row offsets.
		limit := int(min(uint64(math.MaxInt), uint64(math.MaxUint32)))
		if rows == 0 || rows > limit {
			rows = limit
		}
	}
	if backend.StreamsWrites(b.e.cfg.Backend) {
		return rows
	}
	// Whole-object backends retain encoded columns until finish; leave room for sidecars.
	buffered := max(int(max(b.target-b.baseBytes(), 0)/256), 1)
	if rows > 0 {
		return min(rows, buffered)
	}
	return buffered
}

func (b *headPartBuilder) reserve(bytes int64) error {
	return b.reservePhase(bytes, "numeric")
}

func (b *headPartBuilder) reservePhase(bytes int64, phase string) error {
	if b.fixedLimit > 0 {
		b.checkedPrivate = max(b.checkedPrivate, bytes)
		if bytes > b.fixedLimit {
			return errHeadJobBudget
		}
		return nil
	}
	if b.plan != nil {
		return b.reservePlan(bytes, phase)
	}
	if phase == "metadata" && bytes > b.reserved {
		rounded := max(bytes, buildbudget.Add(b.reserved, max(b.reserved/2, 1<<20)))
		if b.e.cfg.TryFlushAdmission == nil {
			bytes = rounded
		} else if b.release != nil && b.tryMetadataGrowth(rounded, bytes) {
			return nil
		}
	}
	if b.release != nil {
		b.release()
		b.release = nil
	}
	if b.e.cfg.FlushAdmission == nil {
		b.release = func() {}
	} else {
		var err error
		start := time.Now()
		b.release, err = b.e.cfg.FlushAdmission(b.ctx, bytes)
		if err != nil {
			return err
		}
		b.e.cfg.Obs.Flush.Reservation(b.ctx, phase, bytes, b.target, time.Since(start))
	}
	b.reserved = bytes
	return nil
}

func (b *headPartBuilder) tryMetadataGrowth(rounded, exact int64) bool {
	for _, want := range [2]int64{rounded, exact} {
		if release, ok := b.e.cfg.TryFlushAdmission(want - b.reserved); ok {
			prior := b.release
			b.release = func() {
				release()
				prior()
			}
			b.reserved = want
			b.e.cfg.Obs.Flush.Reservation(b.ctx, "metadata", want, b.target, 0)
			return true
		}
		if want == exact {
			break
		}
	}
	return false
}

func (b *headPartBuilder) addRun(ref uint32, run headSampleRun, followingRows int) error {
	buf := run.view()
	if len(b.entries) == cap(b.entries) {
		if err := b.flushRun(); err != nil {
			return err
		}
	}
	if err := b.prepareWriter(); err != nil {
		return err
	}
	ordered := ascendingInt64(buf.ts)
	var encoded, materialized, identityWorkspace int64
	if b.view.EncodedDescriptor(int(ref)) == nil {
		encoded = b.view.EncodingBytes(int(ref))
		materialized = b.view.MaterializationBytes(int(ref))
		identityWorkspace = b.view.IdentityWorkspace(int(ref))
	}
	var sorting int64
	if !ordered {
		// sortedWindow retains its tuple scratch and up to three owned numeric columns.
		sorting = buildbudget.Mul(int64(len(buf.ts)), 48)
	}
	single := buildbudget.Add(b.baseBytes(), identityWorkspace)
	single = buildbudget.Add(single, materialized)
	single = buildbudget.Add(single, sorting)
	single = buildbudget.Add(single, buildbudget.Mul(encoded, 4))
	if single > b.target {
		if err := b.flushRun(); err != nil {
			return err
		}
		if err := b.prepareWriter(); err != nil {
			return err
		}
		single = buildbudget.Add(b.baseBytes(), identityWorkspace)
		single = buildbudget.Add(single, materialized)
		single = buildbudget.Add(single, sorting)
		single = buildbudget.Add(single, buildbudget.Mul(encoded, 4))
		if err := b.reserve(single); err != nil {
			return err
		}
	}
	rows := len(buf.ts) + followingRows
	estimate := buildbudget.Add(b.estimate(len(b.entries)+1, encoded, materialized, rows, sorting), identityWorkspace)
	maxRows := b.partRows()
	if len(b.entries) > 0 && (estimate > b.target || maxRows > 0 && b.runRows+int64(rows) > int64(maxRows)) {
		if err := b.flushRun(); err != nil {
			return err
		}
		if err := b.prepareWriter(); err != nil {
			return err
		}
	}
	b.identities.Add(b.view, int(ref))
	estimate = b.estimate(len(b.entries)+1, encoded, materialized, rows, sorting)
	if estimate > b.reserved {
		if err := b.reserve(estimate); err != nil {
			return err
		}
	}
	b.encoded = buildbudget.Add(b.encoded, encoded)
	b.materialized = max(b.materialized, materialized)
	b.sorting = max(b.sorting, sorting)
	b.runRows = buildbudget.Add(b.runRows, int64(rows))
	var work uint16
	if b.plan != nil {
		work = headEntryWork(encoded, materialized, sorting, identityWorkspace, int64(rows))
	}
	b.entries = append(b.entries, headRunEntry{buf: run.buffer, columnRows: run.column.count, ref: ref, ordered: ordered, work: work})
	return nil
}

func (b *headPartBuilder) estimate(entries int, encoded, materialized int64, rows int, sorting int64) int64 {
	n := b.baseBytes()
	identityBytes := b.identities.Bytes()
	if b.fixedLimit > 0 {
		identityBytes = b.fixedIdentityBytes
	}
	n = buildbudget.Add(n, identityBytes)
	n = buildbudget.Add(n, buildbudget.Mul(buildbudget.Add(b.encoded, encoded), 4))
	// Runs, sidecars, references, their serialized forms and slice growth are per identity.
	n = buildbudget.Add(n, buildbudget.Mul(int64(entries), 512))
	n = buildbudget.Add(n, max(b.materialized, materialized))
	n = buildbudget.Add(n, max(b.sorting, sorting))
	if !backend.StreamsWrites(b.e.cfg.Backend) {
		partRows := buildbudget.Add(b.runRows, int64(rows))
		if limit := b.partRows(); limit > 0 {
			partRows = min(partRows, int64(limit))
		}
		n = buildbudget.Add(n, buildbudget.Mul(partRows, 128))
	}
	return n
}

func (b *headPartBuilder) flushRun() error {
	if len(b.entries) == 0 {
		return nil
	}
	if b.plan != nil {
		return b.plan.record(b)
	}
	if err := b.writer.reserveSeries(len(b.entries)); err != nil {
		return err
	}
	for _, entry := range b.entries {
		buf := b.runView(entry)
		ts, values, sf := buf.ts, buf.values, buf.weights()
		if !entry.ordered {
			ts, values, sf = sortedWindow(&buf, minInt64, maxInt64, nil)
		}
		if err := b.appendHeadRun(entry.ref, ts, values, sf); err != nil {
			return err
		}
	}
	if err := b.finish(); err != nil {
		return err
	}
	if b.fixedLimit == 0 {
		clear(b.entries)
		b.entries = b.entries[:0]
	} else {
		// Numeric workers borrow the plan's entries. Descriptor preflight can still read them.
		b.entries = nil
	}
	b.identities.Reset()
	b.fixedIdentityBytes = 0
	b.encoded, b.materialized, b.sorting, b.runRows = 0, 0, 0, 0
	if next := max(b.reservationFloor, buildbudget.Add(b.baseBytes(), b.identities.Bytes())); b.reserved > next {
		return b.reserve(next)
	}
	return nil
}

func (b *headPartBuilder) appendHeadRun(ref uint32, ts []int64, values, sf []float64) error {
	id := b.view.ID(int(ref))
	key, following := idToU128(id), b.followingRun(id).view()
	if len(following.ts) == 0 {
		return b.append(key, ref, ts, values, sf, true)
	}
	if len(ts) == 1 && len(following.ts) == 1 {
		// Encode adjacent singleton generations in one group without allocating a joined run.
		timestamps := [2]int64{ts[0], following.ts[0]}
		points := [2]float64{values[0], following.values[0]}
		var weights []float64
		if sf != nil || following.sf != nil {
			pair := [2]float64{1, bufSF(&following, 0)}
			if sf != nil {
				pair[0] = sf[0]
			}
			weights = pair[:]
		}
		return b.append(key, ref, timestamps[:], points[:], weights, false)
	}
	if err := b.append(key, ref, ts, values, sf, false); err != nil {
		return err
	}
	return b.append(key, ref, following.ts, following.values, following.weights(), false)
}

func (b *headPartBuilder) append(id chunk.U128, ref uint32, ts []int64, values, sf []float64, singleRun bool) error {
	chunkRows := b.e.cfg.MetricBlockRows
	if chunkRows <= 0 {
		chunkRows = DefaultMetricBlockRows
	}
	for lo := 0; lo < len(ts); {
		if err := b.prepareWriter(); err != nil {
			return err
		}
		limit := b.writerRows
		hi := min(lo+chunkRows, len(ts))
		if limit > 0 {
			hi = lo + min(hi-lo, limit-b.writer.rows)
		}
		var weights []float64
		if sf != nil {
			weights = sf[lo:hi]
		}
		if len(b.writer.runs) == 0 || b.writer.runs[len(b.writer.runs)-1].Value != id {
			if err := b.writer.addDiskSeries(b.view, ref, u128ToID(id)); err != nil {
				return err
			}
			b.partRefs = append(b.partRefs, ref)
		}
		if err := b.writer.appendNumericRun(id, ts[lo:hi], values[lo:hi], weights, ts[hi-1], singleRun && len(ts) == 1); err != nil {
			return err
		}
		resident := buildbudget.Add(b.writer.residentBytes(), b.writer.w.FinishBytes())
		if b.fixedLimit > 0 {
			tracked := buildbudget.Add(b.baseBytes(), resident)
			b.trackedPrivate = max(b.trackedPrivate, tracked)
			if err := b.reserve(max(tracked, b.estimate(len(b.entries), 0, 0, 0, 0))); err != nil {
				return err
			}
		}
		b.rows += hi - lo
		lo = hi
		if limit > 0 && b.writer.rows == limit || resident >= b.reserved {
			if err := b.finish(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *headPartBuilder) finish() error {
	if b.writer == nil {
		return nil
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if b.writer.streamIdentities || b.fixedLimit > 0 {
		needed := b.estimate(len(b.entries), 0, 0, 0, 0)
		if b.fixedLimit > 0 || needed > b.reserved {
			if err := b.reserve(needed); err != nil {
				return err
			}
		}
	}
	if b.e.cfg.SeparateSeries && !b.sharedIdentitiesReady {
		b.writer.reserveSeriesMetadata = func(bytes int64) error {
			numeric := buildbudget.Add(b.baseBytes(), buildbudget.Add(b.writer.residentBytes(), b.writer.w.FinishBytes()))
			needed := buildbudget.Add(numeric, bytes)
			if needed > b.reserved {
				return b.reservePhase(needed, "metadata")
			}
			return nil
		}
	}
	p, err := b.writer.finishWithIdentities(b.ctx, b.identitySnapshot(b.partRefs))
	if err != nil {
		return err
	}
	planFlushBlocks(p)
	b.e.cfg.Obs.Flush.OutputSeries(b.ctx, int64(p.index.seriesCount()))
	b.parts = append(b.parts, p)
	b.closedBloomBytes = buildbudget.Add(b.closedBloomBytes, p.idBloom.Load().sizeBytes())
	b.writer = nil
	b.partRefs = b.partRefs[:0]
	return nil
}
