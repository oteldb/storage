package recordengine

import (
	"bufio"
	"context"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/diskguard"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/mergestream"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/timebucket"
	"github.com/oteldb/storage/signal"
)

var errVerticalLimit = errors.New("recordengine: vertical merge exceeded its working limits")

// Each byte column chooses its own chunk boundaries from the values it stages.
// Numeric columns retain the part's common row granularity.
const verticalByteGranuleBytes = 2 << 20

func (e *Engine) canMergeVertically(src []*part, capBytes int64, grant *mergeGrant) bool {
	b := e.cfg.Backend
	if !e.cfg.VerticalMerge || e.cfg.SideStore != nil || mergeReadWhole || len(src) < 2 ||
		grant.bytes <= 0 || grant.bytes > memlimit.MergeBudget(e.cfg.MergeMemoryBytes) ||
		!backend.IsNodeLocal(b) || !backend.StreamsWrites(b) || partsBytes(src) > capBytes && capBytes > 0 {
		return false
	}
	lo, hi := spanOf(src)
	if !timebucket.Fits(lo, hi, timebucket.Top()) || partRows(src) > maxMergeTapeBytes/mergeTapeRunBytes {
		return false
	}
	for _, p := range src {
		if !forwardReadable(p.ranges) || p.tsDisorder.Load() {
			return false
		}
	}
	return true
}

func (e *Engine) verticalGrantBytes(ctx context.Context, src []*part, capBytes int64) int64 {
	return e.verticalGrantWithGrowth(ctx, src, capBytes, 0)
}

func (e *Engine) verticalGrantWithGrowth(ctx context.Context, src []*part, capBytes, bloomColumn int64) int64 {
	if !e.canMergeVertically(src, capBytes, &mergeGrant{bytes: 1}) {
		return 0
	}
	total := memlimit.MergeBudget(e.cfg.MergeMemoryBytes)
	schema := e.cfg.Schema
	window := e.mergeWindow(len(src))
	keys, open, ok := projectionBound(ctx, src, colTs, false, e.mergeGranule, window, total)
	if !ok {
		return 0
	}
	largest := keys + open
	for k := range schema.numInts() + schema.numBytes() {
		isBytes := k >= schema.numInts()
		var name string
		if isBytes {
			name = schema.byteColumn(k - schema.numInts()).Name
		} else {
			name = schema.intColumn(k).Name
		}
		steady, open, ok := projectionBound(ctx, src, name, isBytes, e.mergeGranule, window, total)
		if !ok {
			return 0
		}
		largest = max(largest, steady+open)
	}
	coders, err := e.newMergeCoders(ctx, src)
	if err != nil {
		return 0
	}
	// The projected reader bounds are format-derived. This initial output allowance
	// covers the finish floor and normal writer growth; unusual columns can borrow
	// unused pool capacity before moving on to the next stage.
	output := max(16<<20, partsBytes(src))
	if bloomColumn > 0 {
		staging := int64(block.DefaultSharedDictBytes + 4*verticalByteGranuleBytes + 2*mergeTapeBuffer)
		output = max(output, buildbudget.Add(bloomColumn, staging))
	}
	ask := max(64<<20, buildbudget.Add(largest+coders.workspace()+e.writerFinishFloor(src), output))
	if ask > total {
		return 0
	}
	return ask
}

// tryVertical returns errVerticalLimit only when it is safe to run horizontal
// compaction next. Its partial outputs have never been published.
func (e *Engine) tryVertical(
	ctx context.Context, src []*part, start, capBytes int64, grant *mergeGrant,
) (out, abandoned []*part, err error) {
	out, err = e.compactVertical(ctx, src, start, capBytes, grant)
	if err == nil {
		return out, nil, nil
	}
	var disorder *sourceDisorderError
	switch {
	case errors.Is(err, errVerticalLimit):
		e.discardOutputs(ctx, out)
	case errors.As(err, &disorder):
		src[disorder.src].tsDisorder.Store(true)
		abandoned = out
	default:
		return nil, out, err
	}
	e.cfg.Obs.Merge.RecordPath(ctx, e.cfg.Signal, "vertical", "fallback")
	// Horizontal compaction retains all columns at once. Release the smaller
	// claim before attempting to reserve its workspace.
	var plan mergeGrant
	if grant.writerGrowth > 0 {
		plan = e.planHorizontalWithGrowth(ctx, src, grant.writerGrowth)
		if plan.bytes > memlimit.MergeBudget(e.cfg.MergeMemoryBytes) {
			return nil, abandoned, errMergeDeclined
		}
	} else {
		plan.bytes = e.mergeGrantBytes(ctx, src)
	}
	if plan.bytes > grant.bytes && grant.admit != nil {
		grant.done()
		next, ok, err := e.admitMerge(ctx, plan.bytes, !grant.wait)
		if err != nil {
			return nil, abandoned, err
		}
		if !ok {
			return nil, abandoned, errMergeDeclined
		}
		*grant = *next
	} else {
		grant.bytes = max(grant.bytes, plan.bytes)
	}
	grant.tight, grant.writerGrowth = plan.tight, plan.writerGrowth
	return nil, abandoned, errVerticalLimit
}

func (e *Engine) compactVertical(
	ctx context.Context, src []*part, start, capBytes int64, grant *mergeGrant,
) (out []*part, err error) {
	ctx = obs.WithWritePhase(ctx, "record_merge")
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.Bool("storage.merge.vertical_attempt", true))
	defer func() {
		if errors.Is(err, errVerticalLimit) {
			span.SetAttributes(attribute.Bool("storage.merge.vertical_fallback", true))
		}
	}()
	b := e.cfg.Backend
	space := diskguard.New(diskguard.Reserve{Bytes: e.cfg.MinFreeBytes, Inodes: e.cfg.MinFreeInodes})
	if err := space.Admit(ctx, b, partsBytes(src)+partRows(src)*mergeTapeRunBytes, e.objectsPerPart(true)+1); err != nil {
		return nil, errVerticalLimit
	}

	coders, err := e.newMergeCoders(ctx, src)
	if err != nil {
		return nil, err
	}
	v := verticalMerge{
		e: e, src: src, window: e.mergeWindow(len(src)),
		grant: grant,
		limit: grant.bytes - coders.workspace() - 2*mergeTapeBuffer,
	}
	defer func() {
		metrics := e.cfg.Obs.Merge
		metrics.RecordWorkspace(ctx, e.cfg.Signal, "vertical", "grant", grant.bytes)
		metrics.RecordWorkspace(ctx, e.cfg.Signal, "vertical", "column_peak", v.peak)
	}()
	w, err := newRecordPartStreamWriter(ctx, e, src, coders)
	if err != nil {
		return nil, err
	}
	v.w = w
	defer w.abort()
	private := []*part{{prefix: w.prefix}}

	tape := mergeTape{key: w.prefix + "/merge-order.tmp"}
	obj, err := backend.CreateObject(ctx, b, tape.key)
	if err != nil {
		return private, err
	}
	defer obj.Abort()
	tape.out = bufio.NewWriterSize(obj, mergeTapeBuffer)
	if err := v.keys(ctx, start, &tape); err != nil {
		return private, err
	}
	if w.rows == 0 {
		return nil, nil
	}
	if err := tape.flushRun(); err != nil {
		return private, err
	}
	if err := tape.out.Flush(); err != nil {
		return private, err
	}
	if err := obj.Commit(ctx); err != nil {
		return private, err
	}
	tape.out = nil
	e.cfg.Obs.Merge.RecordSpill(ctx, e.cfg.Signal, tape.bytes)

	for k := range e.cfg.Schema.numInts() {
		if err := v.ints(ctx, &tape, k); err != nil {
			return private, err
		}
		if capBytes > 0 && w.w.EncodedBytes() > capBytes {
			return private, errVerticalLimit
		}
	}
	for k := range e.cfg.Schema.numBytes() {
		if err := v.bytes(ctx, &tape, k); err != nil {
			return private, err
		}
		if capBytes > 0 && w.w.EncodedBytes() > capBytes {
			return private, errVerticalLimit
		}
	}

	if err := backend.DeleteDeferred(ctx, b, tape.key); err != nil {
		return private, err
	}
	if err := v.check(ctx, 0); err != nil {
		return private, err
	}
	// The projected passes have sealed their writers and Bloom sidecars.
	sealed, err := w.finish(ctx, 0)
	if err != nil {
		return private, err
	}
	p, err := openPart(ctx, b, e.cfg.Schema, sealed.prefix, e.cfg.Obs.Corruption, e.readCompressors)
	if err != nil {
		return private, err
	}
	p.minTime, p.maxTime = sealed.minT, sealed.maxT
	span.SetAttributes(
		attribute.Bool("storage.merge.vertical", true),
		attribute.Int64("storage.merge.vertical_tape_bytes", tape.bytes),
		attribute.Int64("storage.merge.vertical_peak_bytes", v.peak),
	)
	zctx.From(ctx).Debug("vertical merge built output",
		zap.String("prefix", e.cfg.Prefix), zap.Int("inputs", len(src)),
		zap.Int("rows", w.rows), zap.Int64("plan_bytes", tape.bytes),
		zap.Int64("accounted_peak_bytes", v.peak), zap.Int64("grant_bytes", grant.bytes))
	return []*part{p}, nil
}

type verticalMerge struct {
	e                   *Engine
	w                   *recordPartStreamWriter
	src                 []*part
	window, limit, peak int64
	bloomBytes          int64
	grant               *mergeGrant
}

func (v *verticalMerge) check(ctx context.Context, held int64) error {
	n := held + v.w.residentBytes() + v.bloomBytes
	v.peak = max(v.peak, n)
	if n <= v.limit {
		return nil
	}
	short := n - v.limit
	available := memlimit.MergeBudget(v.e.cfg.MergeMemoryBytes) - v.grant.bytes
	if v.grant.admit == nil || short > available {
		return errVerticalLimit
	}
	extra := min(available, max(short, 32<<20))
	ok, err := v.grant.top(ctx, extra)
	if err != nil {
		return err
	}
	if !ok {
		if !v.grant.wait {
			return errMergeDeclined
		}
		return errVerticalLimit
	}
	v.limit += extra
	return nil
}

func (v *verticalMerge) columnBound(ctx context.Context, name string, isBytes bool) (int64, error) {
	total := memlimit.MergeBudget(v.e.cfg.MergeMemoryBytes)
	steady, open, ok := projectionBound(ctx, v.src, name, isBytes, v.w.granule, v.window, total)
	if !ok {
		return 0, errVerticalLimit
	}
	return steady, v.check(ctx, steady+open)
}

func projectionBound(
	ctx context.Context, src []*part, name string, isBytes bool, granule int, window, limit int64,
) (steady, open int64, ok bool) {
	for _, p := range src {
		rows := granule
		if name == colTs {
			for _, r := range p.ranges {
				rows = max(rows, r.end-r.start)
			}
		}
		bound, ok := mergeColumnBound(ctx, p, name, isBytes, rows, window)
		if !ok || bound.steady < 0 || bound.open < 0 ||
			bound.steady > limit-steady || bound.open > limit {
			return 0, 0, false
		}
		steady += bound.steady
		open = max(open, bound.open)
	}
	return steady, open, open <= limit-steady
}

func (v *verticalMerge) keys(ctx context.Context, start int64, t *mergeTape) error {
	held, err := v.columnBound(ctx, colTs, false)
	if err != nil {
		return err
	}
	sources := make([]mergeSource, len(v.src))
	defer closeMergeSources(sources)
	for i, p := range v.src {
		c := &partCursor{ranges: p.ranges, rows: p.reader.RowCount()}
		sources[i] = c
		if err := c.ts.open(ctx, p.reader, colTs, v.window); err != nil {
			return err
		}
	}

	var keys mergestream.Keys
	var heap runHeap
	mergeKeys(v.src, &keys)
	for keys.Next() {
		id := keys.Key()
		if err := heap.reset(sources, id, start); err != nil {
			return err
		}
		if err := v.keyRuns(ctx, t, sources, &heap, id, held); err != nil {
			return err
		}
	}

	if err := checkDrained(v.src, sources); err != nil {
		return err
	}
	if v.w.rows == 0 {
		return nil
	}
	if err := v.w.flushStream(); err != nil {
		return err
	}
	if err := v.w.w.SealColumn(colStreamIdx); err != nil {
		return err
	}
	return v.w.w.SealColumn(colTsIdx)
}

func (v *verticalMerge) keyRuns(
	ctx context.Context, t *mergeTape, sources []mergeSource, heap *runHeap, id signal.SeriesID, held int64,
) error {
	for heap.len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := &heap.items[0]
		src, cursor := top.src, sources[top.src].(*partCursor)
		ts, err := top.run.ahead()
		if err != nil {
			return sourceErr(src, err)
		}
		n := len(ts)
		if heap.len() > 1 {
			n = heap.before(ts)
		}
		pos := cursor.pos
		if err := cursor.emit(v.w, src, n); err != nil {
			return sourceErr(src, err)
		}
		if err := v.w.appendRows(idToU128(id), ts[:n]); err != nil {
			return err
		}
		if err := t.append(src, pos, n); err != nil {
			return err
		}
		if err := v.check(ctx, held); err != nil {
			return err
		}
		if err := heap.advance(); err != nil {
			return err
		}
	}
	return nil
}

func (v *verticalMerge) ints(ctx context.Context, t *mergeTape, k int) error {
	name := v.e.cfg.Schema.intColumn(k).Name
	held, err := v.columnBound(ctx, name, false)
	if err != nil {
		return err
	}
	cursors := make([]intCursor, len(v.src))
	defer func() {
		for i := range cursors {
			_ = cursors[i].dec.Close()
		}
	}()
	for i, p := range v.src {
		if err := cursors[i].open(ctx, p.reader, name, v.window); err != nil {
			return err
		}
	}
	if err := t.replay(ctx, v.e.cfg.Backend, v.src, v.w.rows, func(i, lo, hi int) error {
		c := &cursors[i]
		for lo < hi {
			vals, err := c.from(lo, min(hi, lo+v.w.granule))
			if err != nil {
				return err
			}
			if err := v.w.appendInts(k, vals); err != nil {
				return err
			}
			lo += len(vals)
			if err := v.check(ctx, held); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	return v.w.w.SealColumn(colSchemaIdx + k)
}

func (v *verticalMerge) bytes(ctx context.Context, t *mergeTape, k int) error {
	w := v.w
	name := v.e.cfg.Schema.byteColumn(k).Name
	column := colSchemaIdx + v.e.cfg.Schema.numInts() + k
	if err := w.w.BoundByteGranules(column, verticalByteGranuleBytes); err != nil {
		return err
	}
	s := w.sinks[k]
	held, err := v.columnBound(ctx, name, true)
	if err != nil {
		return err
	}
	if err := v.appendBytes(ctx, t, name, k, held); err != nil {
		return err
	}
	if err := w.w.SealColumn(column); err != nil {
		return err
	}
	if len(w.lengthCols) > 0 && w.lengthCols[k] != 0 {
		if err := w.w.SealColumn(w.lengthCols[k]); err != nil {
			return err
		}
	}
	for i := range v.src {
		sb := &w.binds[i*len(w.sinks)+k]
		if sb.stable != nil {
			w.bound--
		}
		if sb.framed != nil {
			w.bound--
		}
		*sb = sourceBindings{}
	}
	if g := w.granuleBlooms[k]; g != nil && g.pages != nil {
		// Directory publication needs the final part size for its byte allowance.
		g.pairs, g.filter = hashPairs{}, nil
	} else {
		if err := g.write(ctx, v.e.cfg.Backend, w.prefix, name); err != nil {
			return errors.Wrap(err, "write granule bloom")
		}
		w.granuleBlooms[k] = nil
	}
	if s == nil || s.bloom == nil {
		return nil
	}
	if err := v.check(ctx, 0); err != nil {
		return err
	}
	data := s.bloom.encode()
	if err := backend.WriteDeferred(ctx, v.e.cfg.Backend, partBloomKey(w.prefix, v.e.cfg.Schema.byteColumn(k)), data); err != nil {
		return err
	}
	s.bloom, s.seen, s.attrs = nil, nil, nil
	v.bloomBytes += 2 * int64(len(data))
	return nil
}

func (v *verticalMerge) appendBytes(ctx context.Context, t *mergeTape, name string, k int, held int64) error {
	cursors := make([]byteCursor, len(v.src))
	defer func() {
		for i := range cursors {
			_ = cursors[i].dec.Close()
		}
	}()
	for i, p := range v.src {
		if err := cursors[i].open(ctx, p.reader, name, v.window); err != nil {
			return err
		}
	}
	return t.replay(ctx, v.e.cfg.Backend, v.src, v.w.rows, func(i, lo, hi int) error {
		c := &cursors[i]
		for lo < hi {
			if err := c.ensure(lo); err != nil {
				return err
			}
			end := min(hi, c.hi, lo+v.w.granule)
			if err := c.emit(v.w, i, k, lo, end); err != nil {
				return err
			}
			if err := v.check(ctx, held); err != nil {
				return err
			}
			lo = end
		}
		return nil
	})
}
