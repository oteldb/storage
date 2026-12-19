package obs

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// imb is a small instrument builder that defers the first error, so a group of related instruments
// is declared without error-checking each line. obs.New surfaces the error (instrument creation only
// fails on an invalid name, which the library controls; the noop meter never fails).
type imb struct {
	m   metric.Meter
	err error
}

func (b *imb) counter(name, desc, unit string) metric.Int64Counter {
	if b.err != nil {
		return nil
	}

	c, err := b.m.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
	b.err = err

	return c
}

func (b *imb) i64hist(name, desc, unit string, bounds ...float64) metric.Int64Histogram {
	if b.err != nil {
		return nil
	}

	opts := []metric.Int64HistogramOption{metric.WithDescription(desc), metric.WithUnit(unit)}
	if len(bounds) > 0 {
		opts = append(opts, metric.WithExplicitBucketBoundaries(bounds...))
	}
	h, err := b.m.Int64Histogram(name, opts...)
	b.err = err

	return h
}

// durationBuckets spans a page-cache backend read (~100µs) to a multi-minute merge. The SDK default
// boundaries (0–10000) assume milliseconds, so a seconds-valued instrument without these lands
// every observation in the first bucket.
var durationBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
	0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300,
}

// f64hist builds a seconds-valued duration histogram (every duration instrument is in seconds).
func (b *imb) f64hist(name, desc string, buckets ...float64) metric.Float64Histogram {
	if b.err != nil {
		return nil
	}

	if len(buckets) == 0 {
		buckets = durationBuckets
	}
	h, err := b.m.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(buckets...))
	b.err = err

	return h
}

func sigAttr(sig string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("signal", sig))
}

// Flush instruments a head→part flush.
type Flush struct {
	total              metric.Int64Counter
	duration           metric.Float64Histogram
	rows               metric.Int64Histogram
	bytes              metric.Int64Counter
	verified           metric.Int64Counter
	descriptorRetries  metric.Int64Counter
	replicaCoveredRows metric.Int64Counter
	reservation        metric.Int64Histogram
	reservationWait    metric.Float64Histogram
	headPhase          metric.Float64Histogram
	outputSeries       metric.Int64Histogram
	generationStarts   metric.Int64Counter
	buildWorkers       metric.Int64Histogram
	buildJobs          metric.Int64Histogram
	buildFallbacks     metric.Int64Counter
	buildMemory        metric.Int64Histogram
}

// GenerationStarted records overlapping build attempts, including admission waits.
func (f *Flush) GenerationStarted(ctx context.Context, sig string, overlapping bool) {
	concurrency := "single"
	if overlapping {
		concurrency = "overlapping"
	}
	f.generationStarts.Add(ctx, 1, sigAttr(sig), metric.WithAttributes(attribute.String("concurrency", concurrency)))
}

// BuildMemory records shared, retained, job, held and checked structural workspace by component.
func (f *Flush) BuildMemory(ctx context.Context, component string, bytes int64) {
	f.buildMemory.Record(ctx, bytes, metric.WithAttributes(attribute.String("component", component)))
}

// BuildPlan records admitted worker concurrency and queued jobs for a flush attempt.
func (f *Flush) BuildPlan(ctx context.Context, workers, jobs int) {
	f.buildWorkers.Record(ctx, int64(workers))
	f.buildJobs.Record(ctx, int64(jobs))
}

// BuildFallback records a bounded parallel plan retried through the sequential builder.
func (f *Flush) BuildFallback(ctx context.Context, reason string) {
	f.buildFallbacks.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// Reservation records admitted flush workspace and its wait, separately from the part target.
func (f *Flush) Reservation(ctx context.Context, phase string, reserved, target int64, wait time.Duration) {
	phaseOpt := metric.WithAttributes(attribute.String("phase", phase))
	f.reservation.Record(ctx, reserved, phaseOpt, metric.WithAttributes(attribute.String("component", "reserved")))
	f.reservation.Record(ctx, target, phaseOpt, metric.WithAttributes(attribute.String("component", "target")))
	f.reservationWait.Record(ctx, wait.Seconds(), phaseOpt)
}

// HeadPhase records elapsed time for one bounded phase of metric head ingestion or publication.
func (f *Flush) HeadPhase(ctx context.Context, phase string, elapsed time.Duration) {
	f.headPhase.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attribute.String("phase", phase)))
}

// ReplicaCoveredRows counts replica rows retired by a committed batch coverage proof.
func (f *Flush) ReplicaCoveredRows(ctx context.Context, rows int64) {
	f.replicaCoveredRows.Add(ctx, rows)
}

// OutputSeries records distinct series in each published flush candidate.
func (f *Flush) OutputSeries(ctx context.Context, n int64) { f.outputSeries.Record(ctx, n) }

// VerificationCache records exact canonical-proof probes, independent of page caching.
func (f *Flush) VerificationCache(ctx context.Context, hits, misses int64) {
	f.verified.Add(ctx, hits, metric.WithAttributes(attribute.String("result", "hit")))
	f.verified.Add(ctx, misses, metric.WithAttributes(attribute.String("result", "miss")))
}

// HeadMembership counts verification probes satisfied by a confirmed head proof.
func (f *Flush) HeadMembership(ctx context.Context, count int64) {
	if count != 0 {
		f.verified.Add(ctx, count, metric.WithAttributes(attribute.String("result", "confirmed_head")))
	}
}

// DescriptorPlanRetry records a delta plan invalidated before installing its root.
func (f *Flush) DescriptorPlanRetry(ctx context.Context) { f.descriptorRetries.Add(ctx, 1) }

// Record accounts one flush: the row count and part bytes written, and the wall time dur, for the
// given signal. bytes is the ingest side of write amplification — what merges rewrite is measured
// against it.
func (f *Flush) Record(ctx context.Context, sig string, dur time.Duration, rows, bytes int64) {
	a := tenantSignalAttr(ctx, sig)
	f.total.Add(ctx, 1, a)
	f.duration.Record(ctx, dur.Seconds(), a)

	if rows > 0 {
		f.rows.Record(ctx, rows, a)
	}

	if bytes > 0 {
		f.bytes.Add(ctx, bytes, a)
	}
}

// Merge instruments a background merge (compaction/retention/downsample/recompress).
type Merge struct {
	total            metric.Int64Counter
	duration         metric.Float64Histogram
	parts            metric.Int64Histogram
	bytesIn          metric.Int64Counter
	bytesOut         metric.Int64Counter
	deferred         metric.Int64Counter
	orderDeferred    metric.Int64Counter
	over             metric.Int64Counter
	nonReducing      metric.Int64Counter
	earlyStop        metric.Int64Counter
	discarded        metric.Int64Counter
	rewriteBackoff   metric.Int64Counter
	plans            metric.Int64Counter
	planParts        metric.Int64Histogram
	planBytes        metric.Int64Histogram
	outputs          metric.Int64Histogram
	refused          metric.Int64Counter
	recordPaths      metric.Int64Counter
	recordBatch      metric.Int64Histogram
	activeBuilds     metric.Int64UpDownCounter
	recordDecision   metric.Int64Counter
	recordScheduling metric.Int64Counter
	promotionWait    metric.Float64Histogram
	promotionSince   metric.Int64Gauge
	recordWorkspace  metric.Int64Histogram
	recordSeals      metric.Int64Counter
	recordSpill      metric.Int64Counter
}

// RecordPath counts decisions, starts, fallbacks and publications by record merge path.
func (m *Merge) RecordPath(ctx context.Context, sig, mode, stage string) {
	m.recordPaths.Add(ctx, 1, tenantSignalAttr(ctx, sig), metric.WithAttributes(
		attribute.String("mode", mode), attribute.String("stage", stage)))
}

// RecordBatch records how many jobs were admitted to the same record merge turn.
func (m *Merge) RecordBatch(ctx context.Context, sig string, jobs int64) {
	m.recordBatch.Record(ctx, jobs, tenantSignalAttr(ctx, sig))
}

// BuildStarted counts an active build until its worker exits.
func (m *Merge) BuildStarted(ctx context.Context, sig string) func() {
	a := tenantSignalAttr(ctx, sig)
	m.activeBuilds.Add(ctx, 1, a)
	return func() { m.activeBuilds.Add(ctx, -1, a) }
}

// RecordDecision separates record planning failures from admission and disk refusals.
func (m *Merge) RecordDecision(ctx context.Context, sig, mode, reason string) {
	m.recordDecision.Add(ctx, 1, tenantSignalAttr(ctx, sig),
		metric.WithAttributes(attribute.String("mode", mode), attribute.String("reason", reason)))
}

// RecordScheduling counts ordinary record merge outcomes by tier and scheduling trigger.
func (m *Merge) RecordScheduling(ctx context.Context, sig, tier, trigger, outcome string) {
	m.recordScheduling.Add(ctx, 1, tenantSignalAttr(ctx, sig), metric.WithAttributes(
		attribute.String("tier", tier), attribute.String("trigger", trigger), attribute.String("outcome", outcome)))
}

// RecordPromotionWait records how long a wider merge tier waited before a job started.
func (m *Merge) RecordPromotionWait(ctx context.Context, sig, tier string, elapsed time.Duration) {
	m.promotionWait.Record(ctx, max(elapsed.Seconds(), 0), tenantSignalAttr(ctx, sig),
		metric.WithAttributes(attribute.String("tier", tier)))
}

// RecordPromotionPendingSince records the Unix timestamp of a pending promotion, or zero.
func (m *Merge) RecordPromotionPendingSince(ctx context.Context, sig, tier string, since time.Time) {
	var seconds int64
	if !since.IsZero() {
		seconds = since.Unix()
	}
	m.promotionSince.Record(ctx, seconds, tenantSignalAttr(ctx, sig),
		metric.WithAttributes(attribute.String("tier", tier)))
}

// RecordWorkspace observes a planned, granted, or measured quantity for a record merge.
func (m *Merge) RecordWorkspace(ctx context.Context, sig, mode, measurement string, bytes int64) {
	if bytes > 0 {
		m.recordWorkspace.Record(ctx, bytes, tenantSignalAttr(ctx, sig),
			metric.WithAttributes(attribute.String("mode", mode), attribute.String("measurement", measurement)))
	}
}

// RecordSeals counts early horizontal writer seals by limit.
func (m *Merge) RecordSeals(ctx context.Context, sig, limit string, count int) {
	if count > 0 {
		m.recordSeals.Add(ctx, int64(count), tenantSignalAttr(ctx, sig),
			metric.WithAttributes(attribute.String("limit", limit)))
	}
}

// RecordSpill accounts the vertical row-order tape committed to disk.
func (m *Merge) RecordSpill(ctx context.Context, sig string, bytes int64) {
	if bytes > 0 {
		m.recordSpill.Add(ctx, bytes, tenantSignalAttr(ctx, sig))
	}
}

// Plan separates memory selection from process-pool admission for numeric merges.
func (m *Merge) Plan(ctx context.Context, sig, outcome string,
	candidates, selected, resident, open, scratch, metadata, floor, allowance int64,
) {
	opts := metric.WithAttributes(attribute.String("signal", sig), attribute.String("outcome", outcome))
	m.plans.Add(ctx, 1, opts)
	for _, component := range []struct {
		name  string
		value int64
	}{{"candidates", candidates}, {"selected", selected}} {
		m.planParts.Record(ctx, component.value, opts, metric.WithAttributes(attribute.String("component", component.name)))
	}
	for _, component := range []struct {
		name  string
		value int64
	}{
		{"input_resident", resident},
		{"open_transient", open},
		{"series_scratch", scratch},
		{"metadata", metadata},
		{"output_floor", floor},
		{"allowance", allowance},
	} {
		m.planBytes.Record(ctx, component.value, opts, metric.WithAttributes(attribute.String("component", component.name)))
	}
}

// Outputs records parts published by a merge, separately from source parts.
func (m *Merge) Outputs(ctx context.Context, sig string, parts int64) {
	m.outputs.Record(ctx, parts, tenantSignalAttr(ctx, sig))
}

// AdmissionRefused identifies the process pool that refused a reservation.
func (m *Merge) AdmissionRefused(ctx context.Context, pool string) {
	m.refused.Add(ctx, 1, metric.WithAttributes(attribute.String("pool", pool)))
}

// Record accounts one merge that compacted partsIn source parts of bytesIn bytes into bytesOut
// bytes in dur, for the given signal. The byte pair is what makes write amplification visible:
// bytesOut against storage.flush.bytes is how many times the engine rewrites what it ingests, and
// bytesOut/bytesIn is what one merge cycle gains.
func (m *Merge) Record(ctx context.Context, sig string, dur time.Duration, partsIn, bytesIn, bytesOut int64) {
	a := tenantSignalAttr(ctx, sig)
	m.total.Add(ctx, 1, a)
	m.duration.Record(ctx, dur.Seconds(), a)

	if partsIn > 0 {
		m.parts.Record(ctx, partsIn, a)
	}

	if bytesIn > 0 {
		m.bytesIn.Add(ctx, bytesIn, a)
	}

	if bytesOut > 0 {
		m.bytesOut.Add(ctx, bytesOut, a)
	}
}

// Deferred accounts one merge that had work to do and no memory budget to do it with, so it
// compacted nothing and left the parts for the next cycle. A rate above zero says compaction is
// bounded by [Options.MergeMemoryBytes], which is the number to raise if part counts climb.
func (m *Merge) Deferred(ctx context.Context, sig string) {
	m.deferred.Add(ctx, 1, tenantSignalAttr(ctx, sig))
}

// OrderDeferred accounts a merge deferred to preserve newer sample precedence.
func (m *Merge) OrderDeferred(ctx context.Context, sig string) {
	m.orderDeferred.Add(ctx, 1, tenantSignalAttr(ctx, sig))
}

// NonReducing accounts an ordinary merge whose output did not reduce parts or apply a required transformation.
func (m *Merge) NonReducing(ctx context.Context, sig string) {
	m.nonReducing.Add(ctx, 1, tenantSignalAttr(ctx, sig))
}

// EarlyStop counts ordinary merges stopped before writing a non-reducing output.
func (m *Merge) EarlyStop(ctx context.Context, sig, limit string) {
	m.earlyStop.Add(ctx, 1, tenantSignalAttr(ctx, sig), metric.WithAttributes(attribute.String("limit", limit)))
}

// Discarded records stored column bytes discarded after rejecting an ordinary merge.
func (m *Merge) Discarded(ctx context.Context, sig string, bytes int64) {
	m.discarded.Add(ctx, bytes, tenantSignalAttr(ctx, sig))
}

// RewriteBackoff records a record merge bucket exhausting its speculative rewrite budget.
func (m *Merge) RewriteBackoff(ctx context.Context, sig string) {
	m.rewriteBackoff.Add(ctx, 1, tenantSignalAttr(ctx, sig))
}

// OverBudget accounts bytes a merge needed beyond the whole process merge budget: it ran alone, with
// the whole budget reserved, and held that much more.
func (m *Merge) OverBudget(ctx context.Context, sig string, bytes int64) {
	m.over.Add(ctx, bytes, tenantSignalAttr(ctx, sig))
}

// Parts reports the merge selector's view of a signal's flushed parts as gauges: how many parts
// there are, how many are sealed (no merge will reconsider them), how many a merge may still take,
// how many the next merge would select, and the seal threshold in effect. Gauges rather than a log
// line because the question they answer — is compaction ever going to reduce this part count? — is
// asked of a dashboard over time, not of one cycle.
type Parts struct {
	total           metric.Int64Gauge
	sealed          metric.Int64Gauge
	backlog         metric.Int64Gauge
	candidates      metric.Int64Gauge
	forceCandidates metric.Int64Gauge
	stale           metric.Int64Gauge
	capBytes        metric.Int64Gauge
	bytes           metric.Int64Gauge
	orphans         metric.Int64Counter
	deferred        metric.Int64Counter
	reserved        metric.Int64Counter
}

// PartShape is one signal's part shape as [Parts.Record] publishes it. Stale marks candidate counts
// carried over from an earlier cycle.
type PartShape struct {
	Total, Sealed, Backlog, Candidates, ForceCandidates, CapBytes, Bytes int64
	Stale                                                                bool
}

// Record publishes one signal's part shape, summed over the tenants this node holds. The values are
// tagged by signal only: tenant ids are unbounded, and [storage.Storage.Inspect] is the per-tenant
// surface.
func (p *Parts) Record(ctx context.Context, sig string, sh PartShape) {
	a := sigAttr(sig)
	p.total.Record(ctx, sh.Total, a)
	p.sealed.Record(ctx, sh.Sealed, a)
	p.backlog.Record(ctx, sh.Backlog, a)
	p.candidates.Record(ctx, sh.Candidates, a)
	p.forceCandidates.Record(ctx, sh.ForceCandidates, a)

	var stale int64
	if sh.Stale {
		stale = 1
	}

	p.stale.Record(ctx, stale, a)
	p.capBytes.Record(ctx, sh.CapBytes, a)
	p.bytes.Record(ctx, sh.Bytes, a)
}

// OrphansSwept accounts n part objects the open-time sweep deleted because no index entry names
// them: what failed flushes and merges of an earlier process left behind. A zero n is ignored.
func (p *Parts) OrphansSwept(ctx context.Context, sig string, n int64) {
	if n > 0 {
		p.orphans.Add(ctx, n, sigAttr(sig))
	}
}

// OrphansDeferred accounts n unnamed part objects the sweep left in place because their part is
// younger than the orphan grace, so it may be a writer's uncommitted part. A zero n is ignored.
func (p *Parts) OrphansDeferred(ctx context.Context, sig string, n int64) {
	if n > 0 {
		p.deferred.Add(ctx, n, sigAttr(sig))
	}
}

// ReservedTenantSkipped accounts one tenant (or engine prefix) left untouched because its id is
// reserved, by where it was found.
func (p *Parts) ReservedTenantSkipped(ctx context.Context, source string) {
	p.reserved.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source)))
}

// Fetch instruments a fetch over the head ∪ parts.
type Fetch struct {
	total        metric.Int64Counter
	duration     metric.Float64Histogram
	series       metric.Int64Histogram
	rows         metric.Int64Histogram
	partsScanned metric.Int64Counter
	budgetForced metric.Int64Counter
	ambiguous    metric.Int64Counter
	readRefused  metric.Int64Counter
	readPeak     metric.Int64Histogram
}

// ForcedAdmission accounts one query admitted over the decode-memory ceiling because its wait made
// no progress. It is a liveness escape, so a non-zero rate means the budget is oversubscribed (or a
// caller holds several unscoped reads open) and the ceiling is not holding.
func (f *Fetch) ForcedAdmission(ctx context.Context, sig string) {
	f.budgetForced.Add(ctx, 1, sigAttr(sig))
}

// ReadBudget records a record fetch's peak reservation and whether admission rejected it.
func (f *Fetch) ReadBudget(ctx context.Context, sig string, peak int64, refused bool) {
	a := tenantSignalAttr(ctx, sig)
	if refused {
		f.readRefused.Add(ctx, 1, a)
	}
	if peak > 0 {
		f.readPeak.Record(ctx, peak, a)
	}
}

// AmbiguousTies accounts n timestamps at which a read met downsample representatives of different
// aggregations and returned one's. Parts written under different policies for one tenant cause it.
func (f *Fetch) AmbiguousTies(ctx context.Context, sig string, n int64) {
	f.ambiguous.Add(ctx, n, sigAttr(sig))
}

// Record accounts one fetch (matched `series` series, scanned `partsScanned` parts, returned
// `rows` rows, took dur) for the given signal.
func (f *Fetch) Record(ctx context.Context, sig string, dur time.Duration, series, partsScanned, rows int64) {
	a := tenantSignalAttr(ctx, sig)
	f.total.Add(ctx, 1, a)
	f.duration.Record(ctx, dur.Seconds(), a)
	f.series.Record(ctx, series, a)
	f.rows.Record(ctx, rows, a)

	if partsScanned > 0 {
		f.partsScanned.Add(ctx, partsScanned, a)
	}
}

// Backend instruments the L1 object-store operations.
type Backend struct {
	ops         metric.Int64Counter
	bytes       metric.Int64Counter
	objectBytes metric.Int64Counter
	latency     metric.Float64Histogram
}

// Record accounts one backend op (read/write/list/delete/cas) with its result (ok/not_found/error),
// wall time dur, and the bytes it moved (0 for none).
func (b *Backend) Record(ctx context.Context, op, result string, dur time.Duration, bytes int64) {
	opAttr := metric.WithAttributes(attribute.String("op", op))
	b.ops.Add(ctx, 1, metric.WithAttributes(attribute.String("op", op), attribute.String("result", result)))
	b.latency.Record(ctx, dur.Seconds(), opAttr)

	if bytes > 0 {
		b.bytes.Add(ctx, bytes, opAttr)
	}
}

// ObjectWrite adds object payload bytes by kind, owning phase, and outcome.
func (b *Backend) ObjectWrite(ctx context.Context, kind, outcome string, bytes int64) {
	if bytes > 0 {
		b.objectBytes.Add(ctx, bytes, metric.WithAttributes(
			attribute.String("kind", kind), attribute.String("phase", WritePhase(ctx)), attribute.String("result", outcome)))
	}
}

// RPC instruments the node-to-node cluster transport's reliability behavior: how often calls are
// attempted, retried, or hedged (an opportunistic concurrent attempt fired because the in-flight one
// was slow). Counts are tagged by op ("read"/"write"/"series"/"side"), so a rising retry/hedge rate
// localizes a degrading link or peer.
type RPC struct {
	attempts   metric.Int64Counter
	retries    metric.Int64Counter
	hedges     metric.Int64Counter
	absent     metric.Int64Counter
	incomplete metric.Int64Counter
	unanswered metric.Int64Counter
}

func opAttr(op string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("op", op))
}

// Attempt accounts one completed transport attempt (including the first) for op, tagged with how it
// ended: "ok", "timeout" (the per-attempt deadline fired), "canceled" (the caller went away) or
// "error". It is recorded on completion rather than on launch precisely so the result is known —
// without it the retry and hedge counters describe reactions to failures the attempt counter never
// admits to, and no error rate can be computed.
func (r *RPC) Attempt(ctx context.Context, op, result string) {
	r.attempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String("op", op), attribute.String("result", result)))
}

// Retry accounts one sequential retry for op.
func (r *RPC) Retry(ctx context.Context, op string) { r.retries.Add(ctx, 1, opAttr(op)) }

// ShardAbsent accounts one read of a shard this node is a ring owner of but holds no data for, so
// the read failed over to another owner instead of answering empty. A sustained rate means the ring
// and the data disagree — a rebalance whose backfill has not caught up, or a lagging membership view.
func (r *RPC) ShardAbsent(ctx context.Context, op string) { r.absent.Add(ctx, 1, opAttr(op)) }

// ShardIncomplete accounts one read of a shard this node holds but cannot fully answer for, so the
// read failed over to another owner. Two facts raise it: a head the shard held unflushed and this
// node came back without, and a part its index names that it cannot read and repair has not got
// back. The first clears when the shard's parts cover the window, the second when repair succeeds or
// the loss is acknowledged as a hole.
func (r *RPC) ShardIncomplete(ctx context.Context, op string) { r.incomplete.Add(ctx, 1, opAttr(op)) }

// ReadIncomplete accounts one read that failed because no owner could answer it completely: every
// owner disclaimed and at least one of them held the shard and knew it was short. Unlike
// [RPC.ShardIncomplete] — a failover, which the query survives — this is the query's error, so any
// non-zero rate is user-visible unavailability and the direct measure of what repair owes.
func (r *RPC) ReadIncomplete(ctx context.Context, op string) { r.unanswered.Add(ctx, 1, opAttr(op)) }

// Hedge accounts one hedged (opportunistic concurrent) attempt for op.
func (r *RPC) Hedge(ctx context.Context, op string) { r.hedges.Add(ctx, 1, opAttr(op)) }

func newRPC(m metric.Meter) (*RPC, error) {
	b := &imb{m: m}
	r := &RPC{
		attempts: b.counter("storage.rpc.attempts", "cluster RPC attempts (incl. first), by result", "{attempt}"),
		retries:  b.counter("storage.rpc.retries", "cluster RPC sequential retries", "{retry}"),
		hedges:   b.counter("storage.rpc.hedges", "cluster RPC hedged (concurrent) attempts", "{hedge}"),
		absent:   b.counter("storage.rpc.shard_absent", "shard reads failed over because the owner holds no data", "{read}"),
		incomplete: b.counter("storage.rpc.shard_incomplete",
			"shard reads failed over because the owner's copy is missing data", "{read}"),
		unanswered: b.counter("storage.rpc.read_incomplete",
			"reads failed because no owner could answer the window completely", "{read}"),
	}

	return r, b.err
}

func newBackend(m metric.Meter) (*Backend, error) {
	b := &imb{m: m}
	bk := &Backend{
		ops:         b.counter("storage.backend.ops", "backend object-store operations", "{op}"),
		objectBytes: b.counter("storage.backend.object_write_bytes", "object write payload bytes by kind, phase and outcome", "By"),
		bytes:       b.counter("storage.backend.bytes", "bytes read from / written to the backend", "By"),
		latency:     b.f64hist("storage.backend.latency", "backend operation wall time"),
	}

	return bk, b.err
}

// WAL instruments the write-ahead log. The recording methods use a background context (the WAL
// writer carries none) and are called at append/fsync/rotation granularity, never per sample.
type WAL struct {
	assignedBytes         metric.Int64Counter
	assignedRegistrations metric.Int64Counter
	assignedSamples       metric.Int64Counter
	assignedSeriesRuns    metric.Int64Counter

	references   metric.Int64Counter
	omitted      metric.Int64Counter
	packedBlocks metric.Int64Counter
	written      metric.Int64Counter
	appends      metric.Int64Counter
	fsyncs       metric.Int64Counter
	syncDuration metric.Float64Histogram
	rotations    metric.Int64Counter
	segments     metric.Int64Gauge
	bytes        metric.Int64Gauge
	syncFails    metric.Int64Counter
	failing      metric.Int64Gauge
}

// DescriptorsOmitted accounts for primary WAL registrations already recoverable on this shard.
func (w *WAL) DescriptorsOmitted(ctx context.Context, n int) {
	if n > 0 {
		w.omitted.Add(ctx, int64(n))
	}
}

// References accounts for first-sample series references to published descriptors.
func (w *WAL) References(n int) {
	if n > 0 {
		w.references.Add(context.Background(), int64(n))
	}
}

// PackedBlocks accounts for frames carrying multiple WAL references.
func (w *WAL) PackedBlocks(n int) {
	if n > 0 {
		w.packedBlocks.Add(context.Background(), int64(n))
	}
}

// Written accounts for bytes passed successfully to the WAL file, including torn writes.
func (w *WAL) Written(n int) { w.written.Add(context.Background(), int64(n)) }

// Append accounts one WAL record-batch append.
func (w *WAL) Append() { w.appends.Add(context.Background(), 1) }

// Fsync accounts one WAL fsync.
func (w *WAL) Fsync(elapsed time.Duration) {
	ctx := context.Background()
	w.fsyncs.Add(ctx, 1)
	w.syncDuration.Record(ctx, elapsed.Seconds())
}

// Rotate accounts one WAL segment rotation.
func (w *WAL) Rotate() { w.rotations.Add(context.Background(), 1) }

// SyncFailed accounts n failed background fsyncs and publishes whether the last sync pass failed.
// A zero n with failing false is the recovery.
func (w *WAL) SyncFailed(ctx context.Context, n int64, failing bool) {
	if n > 0 {
		w.syncFails.Add(ctx, n)
	}

	w.failing.Record(ctx, boolGauge(failing))
}

func newWAL(m metric.Meter) (*WAL, error) {
	b := &imb{m: m}
	w := &WAL{
		assignedBytes:         b.counter("storage.wal.assigned.bytes", "Local assigned metric WAL frame bytes by component", "By"),
		assignedRegistrations: b.counter("storage.wal.assigned.registrations", "Assigned series registrations written locally", "{frame}"),
		assignedSamples:       b.counter("storage.wal.assigned.samples", "Samples written to the assigned metric WAL", "{sample}"),
		assignedSeriesRuns:    b.counter("storage.wal.assigned.series_runs", "Series runs written to the assigned metric WAL", "{run}"),

		references:   b.counter("storage.wal.descriptor_references", "WAL series references to durable metric descriptors", "{frame}"),
		omitted:      b.counter("storage.wal.descriptors_omitted", "recoverable registrations omitted from the primary WAL", "{frame}"),
		packedBlocks: b.counter("storage.wal.packed_blocks", "WAL frames carrying packed singleton references", "{frame}"),
		written:      b.counter("storage.wal.written", "bytes written to WAL files before checkpointing", "By"),
		appends:      b.counter("storage.wal.appends", "WAL record-batch appends", "{append}"),
		syncDuration: b.f64hist("storage.wal.fsync.duration", "WAL fsync wall time"),
		fsyncs:       b.counter("storage.wal.fsyncs", "WAL fsyncs", "{fsync}"),
		rotations:    b.counter("storage.wal.rotations", "WAL segment rotations", "{rotation}"),
		segments:     b.gauge("storage.wal.segments", "WAL segments on disk", "{segment}"),
		bytes:        b.gauge("storage.wal.bytes", "bytes the WAL segments hold", "By"),
		syncFails:    b.counter("storage.wal.sync_failures", "background WAL fsyncs that failed", "{fsync}"),
		failing: b.gauge("storage.wal.sync_failing",
			"1 while background WAL fsyncs are failing", "{node}"),
	}

	return w, b.err
}

// Cluster instruments this node's standing in the cluster member set — the state that decides
// whether any peer routes anything here at all. self_absent is the alertable form of a node
// that is up and serving but missing from etcd: the failure this cannot be inferred from any
// other signal, because the node itself looks perfectly healthy while it is happening.
type Cluster struct {
	selfAbsent metric.Int64Gauge
	fenced     metric.Int64Gauge
	rejoins    metric.Int64Counter
	routed     metric.Int64Counter
	refused    metric.Int64Counter
}

// Routed accounts n points or records this node routed to a shard primary, tagged with the signal
// and how the routing ended: "accepted" (a primary took them), "rejected" (a primary's admission
// refused them) or "failed" (the route errored, so nothing was stored).
//
// It is recorded on the routing node, not the storing one. storage.ingest.accepted is per storing
// engine and storage.flush.* per flushing engine, so on a cluster the node that takes a write in,
// the node that flushes it and the node that ends up holding it are three different nodes, and
// none of those counters describes what a coordinator routed. A zero n is ignored.
func (c *Cluster) Routed(ctx context.Context, n int64, sig, result string) {
	if n <= 0 {
		return
	}

	c.routed.Add(ctx, n, metric.WithAttributes(
		attribute.String("signal", sig), attribute.String("result", result)))
}

// Record publishes this node's membership standing: absent is whether it is currently missing
// from the member set, fenced whether it is past its lease's fence deadline, rejoins the
// re-registrations since the previous call.
func (c *Cluster) Record(ctx context.Context, absent, fenced bool, rejoins int64) {
	c.selfAbsent.Record(ctx, boolGauge(absent))
	c.fenced.Record(ctx, boolGauge(fenced))

	if rejoins > 0 {
		c.rejoins.Add(ctx, rejoins)
	}
}

// PrimaryRefused accounts one write this node refused to apply as a shard's primary because it
// could not prove it still held the shard.
func (c *Cluster) PrimaryRefused(ctx context.Context, sig string) {
	c.refused.Add(ctx, 1, sigAttr(sig))
}

func boolGauge(v bool) int64 {
	if v {
		return 1
	}

	return 0
}

func newCluster(m metric.Meter) (*Cluster, error) {
	b := &imb{m: m}
	c := &Cluster{
		selfAbsent: b.gauge("storage.cluster.self_absent",
			"1 while this node is running but missing from the cluster member set", "{node}"),
		fenced: b.gauge("storage.cluster.fenced",
			"1 while this node is past its membership lease's fence deadline", "{node}"),
		refused: b.counter("storage.cluster.primary_refusals",
			"writes refused as a shard primary because this node could not prove its claim", "{write}"),
		rejoins: b.counter("storage.cluster.rejoins",
			"times this node re-registered after losing its membership lease", "{rejoin}"),
		routed: b.counter("storage.cluster.routed_points",
			"points and records routed to shard primaries by this node, by result", "{point}"),
	}

	return c, b.err
}

func (b *imb) f64gauge(name, desc, unit string) metric.Float64Gauge {
	if b.err != nil {
		return nil
	}

	g, err := b.m.Float64Gauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
	b.err = err

	return g
}

func (b *imb) gauge(name, desc, unit string) metric.Int64Gauge {
	if b.err != nil {
		return nil
	}

	g, err := b.m.Int64Gauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
	b.err = err

	return g
}

func newParts(m metric.Meter) (*Parts, error) {
	b := &imb{m: m}
	p := &Parts{
		total:      b.gauge("storage.parts.total", "flushed immutable parts", "{part}"),
		sealed:     b.gauge("storage.parts.sealed", "parts at the merge cap, which no merge reconsiders", "{part}"),
		backlog:    b.gauge("storage.parts.merge_backlog", "unsealed parts a merge may still take", "{part}"),
		candidates: b.gauge("storage.parts.merge_candidates", "parts the next merge would select", "{part}"),
		forceCandidates: b.gauge("storage.parts.merge_force_candidates",
			"parts a forced merge (Admin.CompactNow) would select", "{part}"),
		stale: b.gauge("storage.parts.merge_candidates_stale",
			"1 while the candidate gauges repeat an earlier cycle's, the part sizes being unreadable", "1"),
		capBytes: b.gauge("storage.merge.cap_bytes", "seal threshold in effect for a merged part", "By"),
		bytes:    b.gauge("storage.parts.bytes", "bytes the flushed parts occupy on disk", "By"),
		orphans: b.counter("storage.parts.orphans_swept",
			"part objects no index entry names, deleted by the sweep at open", "{object}"),
		deferred: b.counter("storage.parts.orphans_deferred",
			"unnamed part objects the sweep kept because their part is younger than the grace", "{object}"),
		reserved: b.counter("storage.tenant.reserved_skipped",
			"tenants found on disk, in the WAL, in etcd or at a peer whose id is reserved, left untouched", "{tenant}"),
	}

	return p, b.err
}

func newEngineInstruments(m metric.Meter) (*Flush, *Merge, *Fetch, error) {
	b := &imb{m: m}

	flush := &Flush{
		generationStarts: b.counter("storage.flush.generation_starts",
			"generation build attempts started alone or overlapping, including admission waits", "{generation}"),
		reservation: b.i64hist("storage.flush.reservation.bytes", "flush workspace reservation and part target", "By",
			1<<20, 8<<20, 16<<20, 32<<20, 64<<20, 128<<20, 256<<20, 512<<20, 1<<30, 2<<30),
		headPhase:       b.f64hist("storage.flush.head_phase", "metric head ingestion or publication phase duration"),
		reservationWait: b.f64hist("storage.flush.reservation.wait", "flush workspace admission wait"),
		outputSeries:    b.i64hist("storage.flush.output.series", "distinct series per completed flush candidate", "{series}"),
		buildWorkers:    b.i64hist("storage.flush.build.workers", "admitted builders per flush attempt", "{worker}", 0, 1, 2),
		buildJobs: b.i64hist("storage.flush.build.jobs", "planned jobs per flush attempt, zero for legacy planning", "{job}",
			0, 1, 2, 4, 8, 16, 32, 64),
		buildFallbacks: b.counter("storage.flush.build.fallbacks", "parallel plans retried sequentially", "{attempt}"),
		buildMemory: b.i64hist("storage.flush.build.memory.bytes", "planned and checked flush working sets", "By",
			1<<20, 8<<20, 16<<20, 32<<20, 64<<20, 128<<20, 256<<20, 512<<20, 1<<30),
		verified:           b.counter("storage.series.verification_cache.requests", "shared-series ID membership verification", "{identity}"),
		descriptorRetries:  b.counter("storage.series.descriptor_plan_retries", "stale descriptor delta plans", "{retry}"),
		replicaCoveredRows: b.counter("storage.flush.replica_covered_rows", "replica samples retired by published batch coverage", "{sample}"),
		total:              b.counter("storage.flush.total", "head flushes to a part", "{flush}"),
		duration:           b.f64hist("storage.flush.duration", "flush wall time"),
		rows:               b.i64hist("storage.flush.rows", "rows written per flush", "{row}"),
		bytes:              b.counter("storage.flush.bytes", "part bytes written by flushes", "By"),
	}
	merge := &Merge{
		recordDecision:   b.counter("storage.merge.record.decisions", "Record merge planning and admission decisions", "{attempt}"),
		recordScheduling: b.counter("storage.merge.record.scheduling", "Record compaction scheduling outcomes by tier", "{attempt}"),
		promotionWait: b.f64hist("storage.merge.record.promotion.wait",
			"Time from discovering eligible record promotion work to starting a build",
			0.01, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 21600),
		promotionSince: b.gauge("storage.merge.record.promotion.pending_since",
			"Unix time of the first pending record promotion at a tier, zero when idle", "s"),
		recordWorkspace: b.i64hist("storage.merge.record.workspace.bytes", "Record merge planned, granted, and observed bytes", "By",
			1<<20, 4<<20, 16<<20, 32<<20, 64<<20, 128<<20, 256<<20, 512<<20, 1<<30, 2<<30, 4<<30, 8<<30, 16<<30, 32<<30, 64<<30),
		recordSeals:   b.counter("storage.merge.record.seals", "Early record merge output seals by limit", "{part}"),
		recordSpill:   b.counter("storage.merge.record.spill_bytes", "Record vertical merge row-order tape bytes committed to disk", "By"),
		recordPaths:   b.counter("storage.merge.record.path", "record merge paths by execution stage", "{merge}"),
		recordBatch:   b.i64hist("storage.merge.record.batch_size", "jobs admitted in one record merge turn", "{merge}", 1, 2, 3, 4, 6, 8, 16),
		refused:       b.counter("storage.merge.admission_refused", "process-pool merge refusals by pool, across signals", "{attempt}"),
		plans:         b.counter("storage.merge.plans", "numeric merge planning outcomes and process-pool refusals", "{attempt}"),
		planParts:     b.i64hist("storage.merge.plan.parts", "numeric merge structural and memory-bounded inputs", "{part}"),
		planBytes:     b.i64hist("storage.merge.plan.bytes", "numeric merge estimated workspace by component", "By"),
		outputs:       b.i64hist("storage.merge.parts_out", "parts published per merge", "{part}"),
		total:         b.counter("storage.merge.total", "background merges", "{merge}"),
		duration:      b.f64hist("storage.merge.duration", "merge wall time"),
		parts:         b.i64hist("storage.merge.parts_in", "source parts compacted per merge", "{part}"),
		bytesIn:       b.counter("storage.merge.bytes_in", "part bytes read by merges", "By"),
		bytesOut:      b.counter("storage.merge.bytes_out", "part bytes written by merges", "By"),
		orderDeferred: b.counter("storage.merge.order_deferred", "merges deferred to preserve newer sample precedence", "{merge}"),
		deferred: b.counter("storage.merge.deferred",
			"merges that selected parts but could not claim the process merge memory budget", "{merge}"),
		nonReducing:    b.counter("storage.merge.non_reducing", "ordinary merges discarded without useful output reduction", "{merge}"),
		earlyStop:      b.counter("storage.merge.early_stop", "ordinary merges stopped before writing a non-reducing output", "{merge}"),
		discarded:      b.counter("storage.merge.discarded_bytes", "stored and staged column bytes discarded from non-reducing merges", "By"),
		rewriteBackoff: b.counter("storage.merge.rewrite_backoff", "record merge rewrite budget exhaustions", "{backoff}"),
		over: b.counter("storage.merge.over_budget_bytes",
			"bytes merges needed beyond the whole process merge memory budget", "By"),
	}
	fetch := &Fetch{
		total:        b.counter("storage.fetch.total", "fetch requests served", "{fetch}"),
		duration:     b.f64hist("storage.fetch.duration", "fetch wall time"),
		series:       b.i64hist("storage.fetch.series_matched", "series matched per fetch", "{series}"),
		rows:         b.i64hist("storage.fetch.rows_returned", "rows returned per fetch", "{row}"),
		partsScanned: b.counter("storage.fetch.parts_scanned", "parts scanned across fetches", "{part}"),
		budgetForced: b.counter("storage.fetch.decode_budget_forced_admissions",
			"queries admitted over the decode-memory ceiling after a stalled wait", "{admission}"),
		readRefused: b.counter("storage.fetch.read_budget_refused", "Record fetches rejected by read memory admission", "{request}"),
		readPeak: b.i64hist("storage.fetch.read_budget_peak.bytes", "Peak query-context reservation seen at record fetch completion", "By",
			1<<20, 4<<20, 16<<20, 64<<20, 128<<20, 256<<20, 512<<20, 1<<30, 2<<30, 4<<30, 8<<30),
		ambiguous: b.counter("storage.fetch.rollup_ambiguous_ties",
			"timestamps where a read met downsample representatives of different aggregations", "{tie}"),
	}

	if b.err == nil {
		merge.activeBuilds, b.err = m.Int64UpDownCounter("storage.merge.builds.active",
			metric.WithDescription("Merge builders currently executing"), metric.WithUnit("{job}"))
	}

	return flush, merge, fetch, b.err
}

// Head is the unflushed side of the engine, which no storage.parts.* gauge covers: the rows, bytes
// and streams a flush has yet to make durable, and how long they have been waiting. It is the state
// flush backpressure and the process' resident memory both live in — a head that stops draining
// shows here first, and nowhere else until a part finally appears.
type Head struct {
	bytes         metric.Int64Gauge
	reusableBytes metric.Int64Gauge
	items         metric.Int64Gauge
	series        metric.Int64Gauge
	identityBytes metric.Int64Gauge
	age           metric.Float64Gauge
}

// Record publishes one signal's head, summed over the tenants this node holds (age is the oldest of
// them — the worst flush lag, not an average that a fresh head would hide). series and
// identityBytes span the head's all-time identity set, which a flush does not drain: they are the
// memory that only [storage.Storage] restart or an identity prune returns.
func (h *Head) Record(ctx context.Context, sig string, bytes, items, series, identityBytes int64, age time.Duration) {
	a := sigAttr(sig)
	h.bytes.Record(ctx, bytes, a)
	h.items.Record(ctx, items, a)
	h.series.Record(ctx, series, a)
	h.identityBytes.Record(ctx, identityBytes, a)
	h.age.Record(ctx, age.Seconds(), a)
}

// RecordReusable publishes idle record-head buffer capacity, separate from flushable bytes.
func (h *Head) RecordReusable(ctx context.Context, sig string, bytes int64) {
	h.reusableBytes.Record(ctx, bytes, sigAttr(sig))
}

func newHead(m metric.Meter) (*Head, error) {
	b := &imb{m: m}
	h := &Head{
		bytes:         b.gauge("storage.head.bytes", "buffered bytes a flush has yet to make durable", "By"),
		reusableBytes: b.gauge("storage.head.reusable_bytes", "idle reusable record-head buffer capacity", "By"),
		items:         b.gauge("storage.head.items", "samples or records buffered in the head", "{item}"),
		series:        b.gauge("storage.head.series", "distinct series or streams the identity index holds", "{series}"),
		identityBytes: b.gauge("storage.head.identity_bytes",
			"resident identity state (symbols, index, postings) — memory a flush does not drain", "By"),
		age: b.f64gauge("storage.head.age", "how long the head has been accumulating since its last flush", "s"),
	}

	return h, b.err
}

// Record publishes a signal's WAL footprint: the segments on disk and the bytes they hold. It is
// the durability backlog — segments accumulate exactly while flushes are not retiring them, so a
// rising count is the same stall storage.head.age shows, seen from the disk.
func (w *WAL) Record(ctx context.Context, sig string, segments, bytes int64) {
	a := sigAttr(sig)
	w.segments.Record(ctx, segments, a)
	w.bytes.Record(ctx, bytes, a)
}

// Disk instruments the medium's ability to take what the node accepts. A full disk or an exhausted
// inode table is not a transient backend fault: the node keeps acking writes it cannot store, so
// the two states need separate signals — a gauge that stands while the engine refuses writes, and
// a counter of the writes it refused.
type Disk struct {
	outOfSpace metric.Int64Gauge
	rejected   metric.Int64Counter
}

// Record publishes a signal's disk-pressure state: whether its engine is currently refusing writes
// for want of room, and how many writes it refused since the previous call. Both are published
// together, from the flush that decides the state — the ingest path that counts a rejection carries
// no context of its own, and a counter is as useful at flush cadence as per write.
func (d *Disk) Record(ctx context.Context, sig string, outOfSpace bool, rejected int64) {
	a := sigAttr(sig)

	var v int64
	if outOfSpace {
		v = 1
	}

	d.outOfSpace.Record(ctx, v, a)

	if rejected > 0 {
		d.rejected.Add(ctx, rejected, a)
	}
}

func newDisk(m metric.Meter) (*Disk, error) {
	b := &imb{m: m}
	d := &Disk{
		outOfSpace: b.gauge("storage.disk.out_of_space",
			"1 while an engine refuses writes because the medium is out of bytes or inodes", "{engine}"),
		rejected: b.counter("storage.disk.rejected_writes",
			"writes refused because the medium cannot store them", "{write}"),
	}

	return d, b.err
}
