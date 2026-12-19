package storage

import (
	"context"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/parallel"
	"github.com/oteldb/storage/internal/timebucket"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/scale"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
	"github.com/oteldb/storage/signal/profile"
	"github.com/oteldb/storage/tenant"
	"github.com/oteldb/storage/wal"
)

// Storage is the embeddable entry point (DESIGN.md §5). It is safe for concurrent use.
// Construct with [Open] or [InMemory]; never with a literal.
//
// All ingestion is push-based and OTLP-shaped: methods accept the library's internal,
// []byte-based, zero-alloc ingest batches (e.g. [metric.Metrics]) and return an [Accepted]
// carrying per-OTLP partial-success counts. OTel-Go users convert pdata to these via the
// optional otlp/pdataconv bridge, which keeps pdata off this hot path. Reads go through the
// language-agnostic [Storage.Fetcher] seam; query languages live in the embedder.
//
// All four signals are wired end-to-end: metrics ([Storage.WriteMetrics]/[Storage.Fetcher]) on the
// float-sample engine, and logs, traces, and profiles ([Storage.WriteLogs]/[Storage.WriteTraces]/
// [Storage.WriteProfiles] and their fetchers) on the shared record engine. Metric exemplars ride the
// metrics write and read back through [Storage.ExemplarFetcher] — also a record engine, keyed by the
// metric series identity.
type Storage struct {
	opts    Options
	backend backend.Backend
	tenant  tenant.Resolver
	closed  atomic.Bool

	tmu            sync.Mutex
	tenants        map[signal.TenantID]*engine.Engine
	logTenants     map[signal.TenantID]*recordengine.Engine
	traceTenants   map[signal.TenantID]*recordengine.Engine
	profileTenants map[signal.TenantID]*recordengine.Engine
	// exemplarTenants holds the exemplar engines, keyed like the others. Exemplars ride the metrics
	// write path but land in their own record engine (see exemplars.go).
	exemplarTenants map[signal.TenantID]*recordengine.Engine

	cluster *clusterNode // cluster runtime (membership + replica server + routed writes); nil ⇒ single-node

	// gaps holds, per shard engine, the time range this node recovered without a head and therefore
	// cannot answer for (see cluster_completeness.go). Empty in the steady state and in single-node
	// mode, where there is no other owner to fail over to.
	gapMu sync.RWMutex
	gaps  map[gapKey]readGap

	queryCache scale.Cache // shared results cache for Fetcher; nil ⇒ caching disabled

	profileSymbols *profile.SymbolCache // decoded symbol tables per part; nil ⇒ decoded per call

	// decodeBudget is the process-wide decode-memory admission budget ([Options.DecodeMemoryBytes]),
	// shared by every tenant engine so concurrent queries cannot multiply resident decoded bytes
	// past the cap. nil ⇒ unlimited.
	decodeBudget *engine.DecodeBudget

	// maxQueryBytes is the per-query read bound ([Options.MaxQueryBytes]) resolved once against the
	// process memory budget. 0 ⇒ no limiter is installed at all.
	maxQueryBytes int64

	// recordReadAdmission is shared by record engines across signals and tenants.
	recordReadAdmission *readbudget.Budget
	recordDecodeCache   *block.ScanCache

	// mergePool is the process-wide merge-memory admission budget ([Options.MergeMemoryBytes]),
	// shared by every engine of every signal: they run in one process against one memory limit, and
	// the maintenance loop fans them out together. Without it each engine's per-merge share is
	// arithmetic nobody enforces. nil ⇒ unlimited.
	mergePool   *memlimit.Pool
	buildPool   *memlimit.Pool
	flushMemory int64

	metricHeadBudget  int64
	metricHeadEngines atomic.Int64

	admitMu sync.Mutex                           // guards admit
	admit   map[signal.TenantID]*tenantAdmission // per-tenant admission state (rate valve + counters)
	now     func() int64                         // unix-nano clock for admission and metric merge cutoffs; overridable in tests

	downsampleRejected sync.Map // signal.TenantID → struct{}: tenants already warned of a rejected policy

	obs *obs.Obs // injected logging/tracing/metrics (no-op by default); never nil after Open

	// clusterOpts wraps opts.TracerProvider into cluster.Option once, so every cluster.* RPC call
	// (client and handler mounts) reuses one resolved observability handle instead of re-resolving
	// a tracer per call. cluster's exported functions cannot take *obs.Obs directly — it is internal.
	clusterOpts []cluster.Option

	maintenanceCancel context.CancelFunc
	stopCh            chan struct{}  // closed by Close to stop the maintenance loop
	wg                sync.WaitGroup // tracks the maintenance goroutine

	// flushWake carries the head-size flush trigger ([Options.FlushThresholdBytes]) from the write
	// path to the maintenance loop: a write that leaves an engine's head at or above the threshold
	// pokes it (non-blocking, capacity 1 — a pending poke already covers this one) and the loop
	// flushes the over-threshold engines without waiting out the interval. The loop stays the only
	// flusher, so an engine never has two concurrent flushes reserving the same part sequence.
	flushWake chan struct{}
	mergeWake chan struct{}

	// sizeRetention memoizes each tenant's size-retention cutoff against the part set it was
	// computed from, so an idle cycle costs no part enumeration (see sizeCutoffFor).
	sizeRetention sizeRetentionCache

	// lastCandidates is each signal's last published candidate gauges measured with a known size
	// cutoff, kept through a cycle whose part sizes could not be read (see recordPartShape).
	shapeMu        sync.Mutex
	lastCandidates map[signal.Signal][2]int64
	healthMetrics  *healthMetrics

	ecStats    ecCounters    // cumulative erasure-coding activity (Inspect → ClusterStats.EC)
	maintStats maintCounters // cumulative maintenance-loop activity (Inspect → StoreStats.Maintenance)
	walSync    walSyncCounters
}

// Open constructs a [Storage] from [Options] (DESIGN.md §5). If [Options.Backend] is
// nil it defaults to [backend.Memory]; if the backend is ephemeral and no durability
// is chosen, it defaults to [DurabilityEphemeral] (the in-memory engine).
func Open(ctx context.Context, o Options, opts ...Option) (*Storage, error) {
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.validate(); err != nil {
		return nil, err
	}
	o.applyDefaults()
	if err := o.validateDisabledWAL(); err != nil {
		return nil, err
	}
	s := &Storage{
		opts:            o,
		backend:         o.Backend,
		tenant:          o.Tenancy,
		tenants:         make(map[signal.TenantID]*engine.Engine),
		logTenants:      make(map[signal.TenantID]*recordengine.Engine),
		traceTenants:    make(map[signal.TenantID]*recordengine.Engine),
		profileTenants:  make(map[signal.TenantID]*recordengine.Engine),
		exemplarTenants: make(map[signal.TenantID]*recordengine.Engine),
		admit:           make(map[signal.TenantID]*tenantAdmission),
		now:             func() int64 { return time.Now().UnixNano() },
	}
	if s.tenant == nil {
		s.tenant = tenant.Default()
	}

	if o.DecodeMemoryBytes > 0 {
		s.decodeBudget = engine.NewDecodeBudget(o.DecodeMemoryBytes)
	}

	if o.automaticMetricHead() {
		s.metricHeadBudget = memlimit.MetricHeadBudget()
	}
	s.maxQueryBytes = readbudget.ProcessShare(o.MaxQueryBytes)
	s.recordReadAdmission = newRecordReadAdmission(o.MaxRecordReadBytes, s.maxQueryBytes)
	s.recordDecodeCache = block.NewScanCache(o.RecordDecodeCacheBytes)
	// An opted-out budget (MergeMemoryBytes < 0) is unbounded, and an unbounded pool is not the same
	// thing as a very large one: each merge would ask for the whole of it and they would run one at a
	// time. Install no pool instead.
	if budget := memlimit.MergeBudget(o.MergeMemoryBytes); budget < math.MaxInt64 {
		s.buildPool = memlimit.NewPool(budget)
		s.mergePool = memlimit.NewPool(max(budget-budget/4, 1))
		s.flushMemory = max(budget/4, 1)
	}
	if o.BuildMemoryBytes > 0 {
		if s.mergePool == nil || o.BuildMemoryBytes < s.mergePool.Total() {
			return nil, errOptionInvalid("BuildMemoryBytes requires a bounded merge allowance that fits the build pool")
		}
		s.buildPool = memlimit.NewPool(o.BuildMemoryBytes)
	}
	if o.MetricFlushMemoryBytes > 0 {
		s.flushMemory = o.MetricFlushMemoryBytes
	}
	if s.buildPool != nil && s.flushMemory > s.buildPool.Total() {
		return nil, errOptionInvalid("MetricFlushMemoryBytes must fit the build pool")
	}

	observer, err := obs.New(obs.Config{Logger: o.Logger, TracerProvider: o.TracerProvider, MeterProvider: o.MeterProvider})
	if err != nil {
		return nil, errors.Wrap(err, "init observability")
	}

	s.obs = observer
	s.clusterOpts = []cluster.Option{cluster.WithTracerProvider(o.TracerProvider)}

	// Meter the backend only when a meter is configured, so the default path is the bare backend.
	if o.MeterProvider != nil {
		s.backend = instrumentBackend(s.backend, s.obs.Backend)
	}

	// Wrap the cold tier in the read cache outermost, so a cache hit skips both metering and the
	// backend read. An ephemeral (in-memory) backend is already RAM, so it is never cached.
	if o.ReadCacheBytes > 0 && !s.backend.IsEphemeral() {
		s.backend = backend.CachedWithPostings(s.backend, o.ReadCacheBytes, o.PostingCacheBytes)
	}

	if o.QueryCacheEntries > 0 {
		s.queryCache = scale.NewMemoryCache(o.QueryCacheEntries)
	}

	s.profileSymbols = profile.NewSymbolCache(o.profileSymbolCacheBytes())

	// Recover previously-flushed data from a durable backend so a fresh process serves it.
	if err := s.recover(ctx); err != nil {
		s.releaseWALs()

		return nil, err
	}

	// Join the cluster (membership + replica server + routed writes) when configured.
	if o.Cluster != nil {
		if o.nodeLocalBackendUnshared() {
			s.releaseWALs()

			return nil, errors.Errorf(
				"cluster backend %T is node-private but cluster.Config.PrivateBackend is false: "+
					"flushed parts would not be replicated between nodes, so after a rebalance handoff or a "+
					"replica restart this node answers reads without them and the caller cannot tell that "+
					"from real absence; set PrivateBackend, or use an object store",
				o.Backend)
		}

		// Recovery restores flushed parts and the WAL's head; whatever the shard held unflushed and
		// unlogged here is missing. Record it before joining, so the node never serves a read as a
		// ring owner with a hole in it (cluster_completeness.go).
		s.noteRecoveryGaps()

		if err := s.startCluster(ctx, o.Cluster); err != nil {
			s.releaseWALs()

			return nil, errors.Wrap(err, "start cluster")
		}
	}

	if err := s.startWorkers(ctx); err != nil {
		return nil, err
	}

	s.obs.Logger(ctx).Info("storage opened",
		zap.Bool("clustered", o.Cluster != nil),
		zap.Bool("ephemeral", o.Durability == DurabilityEphemeral),
		zap.Int64("metric_head_budget_bytes", s.metricHeadBudget),
		zap.Duration("flush_interval", time.Duration(o.FlushInterval)))

	return s, nil
}

// InMemory returns a fully in-memory, ephemeral [Storage] (DESIGN.md §5): equivalent
// to [Open] with [backend.Memory] and [DurabilityEphemeral]. It is the default in
// tests — a full ingest+query path with no disk or object store.
func InMemory(opts ...Option) (*Storage, error) {
	all := make([]Option, 0, 2+len(opts))
	all = append(all,
		WithBackend(backend.Memory()),
		WithDurability(DurabilityEphemeral),
	)
	all = append(all, opts...)
	return Open(context.Background(), Options{}, all...)
}

// Close releases all resources. It is idempotent. After [Close], every method on s
// returns [ErrClosed].
func (s *Storage) Close(ctx context.Context) (retErr error) {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	if s.healthMetrics != nil {
		_ = s.healthMetrics.registration.Unregister()
	}
	ctx = obs.WithShutdown(ctx)
	log := s.obs.Logger(ctx).With(zap.String("component", "storage"))
	done := obs.ShutdownPhase(ctx, log, "storage_close")
	defer func() { done(retErr) }()
	maintenanceDone := obs.ShutdownPhase(ctx, log, "maintenance_workers")

	if s.stopCh != nil {
		close(s.stopCh)
		if s.maintenanceCancel != nil {
			s.maintenanceCancel()
		}
		s.wg.Wait()
	}

	maintenanceDone(nil)

	// Final flush: drain every engine's head to a durable part.
	var firstErr error

	// An owner drains while it still holds its claims: once it has left the cluster no commit of its
	// is any tenure's, and the engine closes below would leave every head to the WAL, to be flushed
	// again by whichever node replays or re-replicates it.
	if s.cluster != nil && !s.opts.ReadOnly {
		phaseDone := obs.ShutdownPhase(ctx, log, "flush_owned")
		firstErr = s.flushOwned(ctx)
		phaseDone(firstErr)
	}

	// Leave the cluster first (revoke lease, stop the replica server) so peers stop routing here.
	if s.cluster != nil {
		phaseDone := obs.ShutdownPhase(ctx, log, "cluster_close")
		err := s.cluster.close(ctx)
		phaseDone(err)
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// A read-only store has no head to drain and no WAL to close, and closing an engine flushes —
	// so skipping the engine closes is what keeps [Options.ReadOnly]'s promise at the last step.
	if !s.opts.ReadOnly {
		phaseDone := obs.ShutdownPhase(ctx, log, "close_engines")
		err := s.closeEngines(ctx)
		phaseDone(err)
		if err != nil && firstErr == nil {
			firstErr = err
		}
	} else {
		s.releaseWALs()
	}

	if firstErr != nil {
		s.obs.Logger(ctx).Warn("storage closed with errors", zap.Error(firstErr))
	} else {
		s.obs.Logger(ctx).Info("storage closed")
	}

	return firstErr
}

// Reset discards all ingested data, returning every tenant engine to empty (head and
// flushed parts) without reconstructing the [Storage]. It is intended for tests and
// benchmarks that reuse one store across runs instead of rebuilding it. Reset is only valid
// on an ephemeral (in-memory) backend; on a durable backend it returns [ErrNotEphemeral]
// rather than wipe persisted data. The tenant engines themselves are retained (emptied, not
// dropped), so subsequent writes reuse them.
func (s *Storage) Reset(ctx context.Context) error {
	if s.closed.Load() {
		return errors.Wrap(ErrClosed, "reset")
	}

	if s.opts.ReadOnly {
		return errors.Wrap(ErrReadOnly, "reset")
	}

	if !s.backend.IsEphemeral() {
		return ErrNotEphemeral
	}

	for _, eng := range s.engineSnapshot() {
		if err := eng.Reset(ctx); err != nil {
			return errors.Wrap(err, "reset engine")
		}
	}

	for _, eng := range s.logEngineSnapshot() {
		if err := eng.Reset(ctx); err != nil {
			return errors.Wrap(err, "reset log engine")
		}
	}

	for _, eng := range s.traceEngineSnapshot() {
		if err := eng.Reset(ctx); err != nil {
			return errors.Wrap(err, "reset trace engine")
		}
	}

	for _, eng := range s.profileEngineSnapshot() {
		if err := eng.Reset(ctx); err != nil {
			return errors.Wrap(err, "reset profile engine")
		}
	}

	for _, eng := range s.exemplarEngineSnapshot() {
		if err := eng.Reset(ctx); err != nil {
			return errors.Wrap(err, "reset exemplar engine")
		}
	}

	return nil
}

// WriteMetrics ingests a metrics batch. It projects the internal model, derives each
// point's tenant from its Resource+Scope, and appends to that tenant's engine (indexing
// labels + buffering samples). Returns per-OTLP partial-success counts: rejected counts
// out-of-order drops. (Unsupported point kinds and value-less points never reach here:
// they are filtered and counted by the producer — e.g. the otlp/pdataconv bridge.)
func (s *Storage) WriteMetrics(ctx context.Context, md metric.Metrics) (acc Accepted, err error) {
	ctx, finish := s.writeSpan(ctx, "storage.write.metrics")
	defer finish(&acc, &err)

	if s.closed.Load() {
		return Accepted{}, errors.Wrap(ErrClosed, "write metrics")
	}

	if s.opts.ReadOnly {
		return Accepted{}, errors.Wrap(ErrReadOnly, "write metrics")
	}

	// Exemplars ride the same batch but land in their own engine, best-effort: their counts stay
	// out of the returned Accepted, which reports data points for OTLP partial-success. Deferred so
	// the one call covers both the clustered and local return paths, and skipped when the samples
	// themselves failed — there is nothing to correlate against.
	defer func() {
		if err == nil {
			s.writeExemplars(ctx, md)
		}
	}()

	if s.cluster != nil {
		return s.writeMetricsClustered(ctx, md)
	}

	buffer := metricAppendPool.Get().(*metricAppendBuffer)
	defer func() {
		buffer.reset()
		metricAppendPool.Put(buffer)
	}()
	writer := metricWriter{store: s, buffer: buffer}
	project := metric.Project
	if s.Uses64BitMetricSeriesIDs() {
		project = metric.ProjectSamples
	}
	emitted := project(md, func(batch *metric.Batch) { writer.write(ctx, batch) })
	if writer.err == nil {
		writer.err = writer.flush()
	}
	if writer.err != nil {
		return Accepted{}, writer.err
	}
	total := writer.rejected.total()
	accepted := int64(emitted) - total
	s.emitAdmission(ctx, signal.Metric, accepted, writer.rejected, writer.sampledDropped, writer.overflowed)
	return Accepted{Accepted: accepted, Rejected: total, RejectedReason: writer.rejected.reason()}, nil
}

// Machine-readable admission rejection reasons, shared by the OTLP partial-success reason
// ([rejectTally.reason]) and the admission meta-metrics ([Storage.emitAdmission]).
const (
	reasonOutOfOrder       = "out_of_order"
	reasonRateLimit        = "rate_limit"
	reasonMaxSeries        = "max_series"
	reasonMaxInFlightBytes = "max_in_flight_bytes"
	reasonReservedTenant   = "reserved_tenant"
	reasonOutOfRetention   = "out_of_retention"
)

// defaultMaxPartBytes is the per-part size cap applied when a tenant's policy leaves MaxPartSize
// unset (0). It bounds a part's approximate uncompressed size (real parts compress well below it) so
// size-tiered compaction can seal the top tier, keeping a continuously-ingesting tenant's merge
// working set bounded instead of growing with the dataset (issue 22). An embedder that wants a
// different cap — or the unbounded single-part behavior — sets tenant.Limits.MaxPartSize explicitly.
const defaultMaxPartBytes = 64 << 20 // 64 MiB

// partSizeOrDefault returns the configured per-part cap, or defaultMaxPartBytes when unset. A
// negative value is treated as unset.
func partSizeOrDefault(maxPartSize int64) int64 {
	if maxPartSize <= 0 {
		return defaultMaxPartBytes
	}

	return maxPartSize
}

// metricOverflowLabel marks the synthetic series that absorbs a tenant's metric series past the
// soft cardinality budget (Track 3a).
var metricOverflowLabel = []byte("__overflow__")

// metricOverflow builds the overflow-series identity for a metric series that crossed the soft
// cardinality budget: it keeps only the metric name and adds __overflow__="true", dropping every
// other label (and resource/scope), so all overflowing series of a metric collapse into one bucket.
// That bounds cardinality to ~one extra series per metric name while keeping the metric's sum/count
// approximately right; the embedder treats __overflow__ like any label. It is invoked only on the
// degraded path (a new series past the soft line), so it never costs the steady-state hot path.
func metricOverflow(s signal.Series) signal.Series {
	name, _ := s.Attributes.Get(metric.LabelName)

	return signal.Series{Attributes: signal.NewAttributes(
		signal.KeyValue{Key: metric.LabelName, Value: name},
		signal.KeyValue{Key: metricOverflowLabel, Value: signal.StringValue([]byte("true"))},
	)}
}

// rejectTally accumulates per-reason rejection counts during a write and renders the dominant
// OTLP partial-success reason.
type rejectTally struct {
	retention   int64
	ooo         int64
	rate        int64
	cardinality int64
	inflight    int64
	reserved    int64
}

func (r rejectTally) total() int64 {
	return r.ooo + r.rate + r.cardinality + r.inflight + r.reserved + r.retention
}

// reason returns a machine-readable reason for the rejections. When several reasons fired it
// reports the largest contributor (suffixed to signal it was not the only one), so a producer
// sees the principal valve without losing the fact that others tripped.
func (r rejectTally) reason() string {
	type kv struct {
		name string
		n    int64
	}

	all := []kv{
		{reasonOutOfRetention, r.retention},
		{reasonOutOfOrder, r.ooo},
		{reasonRateLimit, r.rate},
		{reasonMaxSeries, r.cardinality},
		{reasonMaxInFlightBytes, r.inflight},
		{reasonReservedTenant, r.reserved},
	}

	var top kv

	var nonzero int

	for _, c := range all {
		if c.n > 0 {
			nonzero++
		}

		if c.n > top.n {
			top = c
		}
	}

	switch nonzero {
	case 0:
		return ""
	case 1:
		return top.name
	default:
		return top.name + "+others"
	}
}

// Fetcher returns the read seam — a [fetch.Fetcher] over the named tenants' data (head ∪
// flushed parts). It is the storage library's query surface: this is a language-agnostic
// columnar store, so the embedder drives its own query engines (PromQL/LogQL/TraceQL) over
// the fetch contract. The optional query/promql package bridges this to the Prometheus
// storage.Queryable for embedders using the Prometheus engine.
//
// Tenant scoping:
//   - Fetcher(t) — one tenant.
//   - Fetcher(a, b, …) — a fan-out over several tenants (multi-tenant query): results are
//     merged by series id, so a series with equal labels in more than one tenant is federated
//     into one (see [fetch.Merge]). Add a tenant label upstream if per-tenant separation is
//     wanted.
//   - Fetcher() — all tenants that have ingested data (a cross-tenant query).
//
// The returned Fetcher is always usable: with no matching tenant (or after [Close]) it is an
// empty fetcher that yields no series, so callers need not special-case "no data yet".
//
// Scale-out: when [Options.QuerySplitInterval] and/or [Options.QueryCacheEntries] are set, the
// returned fetcher is wrapped with split-by-interval and/or a results cache (the query/scale
// decorators). The cache keys on the explicit tenant set, so it applies only to named-tenant
// queries — a no-arg cross-tenant query is never cached (its tenant membership is dynamic).
func (s *Storage) Fetcher(tenants ...signal.TenantID) fetch.Fetcher {
	if s.closed.Load() {
		return fetch.Merge() // empty
	}

	base, bound := s.baseFetcher(tenants)
	inner := s.scaleWrap(base, tenants)
	if len(tenants) > 0 {
		bound = tenants
	}
	inner = s.retainedQuery(signal.Metric, bound, inner)

	return seedFetcher{inner: inner, obs: s.obs, maxQueryBytes: s.maxQueryBytes, signal: signal.Metric.String()}
}

// withReadBudget installs a read budget of limit bytes unless the caller already installed one.
//
// A cluster caller may declare how much room it still has ([readbudget.WithLimitHint]); that can only
// tighten this node's own limit, never loosen it. The declared value arrives over the network, so a
// node that adopted it outright would let anyone able to reach the read endpoint grant itself an
// unbounded query.
func withReadBudget(ctx context.Context, limit int64) context.Context {
	if readbudget.From(ctx) != nil {
		return ctx
	}

	if hint := readbudget.LimitHint(ctx); hint > 0 && (limit <= 0 || hint < limit) {
		limit = hint
	}

	return readbudget.With(ctx, readbudget.New(limit))
}

// WithQueryBudget returns ctx carrying a fresh read budget at this store's configured limit
// ([Options.MaxQueryBytes]), so every read the query makes — across several fetches, and at every
// layer that materializes bytes — is charged against one allowance.
//
// Install it at the request boundary. Without it each fetch gets its own budget, which still bounds
// each fetch but lets a request that opens several (a TraceQL search runs one fetch per filter
// group; a LogQL evaluation resolves stream labels before fetching records) hold a multiple of the
// limit. It is the read-side twin of [fetch.WithScope], and belongs at the same boundary.
//
// A budget that outlives its query keeps its reservations forever, and the bound then holds nothing
// back — so scope it to the request, never to the process.
func (s *Storage) WithQueryBudget(ctx context.Context) context.Context {
	// Idempotent, like [fetch.WithScope]: a nested install would hand the inner call a fresh
	// allowance and silently uncap the query it was meant to bound.
	if readbudget.From(ctx) != nil {
		return ctx
	}

	return readbudget.With(ctx, readbudget.New(s.maxQueryBytes))
}

// MetricSeries returns the identities of a tenant's metric series matching the label matchers with
// at least one sample in [start, end] (nanoseconds; a zero start AND end disables the time filter).
// It is the metrics twin of [Storage.LogSeries] / [Storage.ProfileSeries], so an embedder can build
// label-name/label-value/series responses without materializing samples — the same answer through
// [Storage.Fetcher] would decode and discard every sample of every matching series, costing
// (cardinality x window) for a list of identities.
//
// In cluster mode it gathers across the tenant's shards: each shard is served locally when this node
// owns it, else from an owner (hedged), re-applying the non-equality matchers to the owner's
// superset. The returned identities alias engine-owned memory; copy them to retain.
func (s *Storage) MetricSeries(
	ctx context.Context, t signal.TenantID, matchers []fetch.Matcher, start, end int64,
) ([]signal.Series, error) {
	if s.closed.Load() {
		return nil, errors.Wrap(ErrClosed, "metric series")
	}

	tid := s.normalizeTenant(t)

	if s.cluster != nil {
		return s.clusterSeries(ctx, signal.Metric, tid, matchers, start, end)
	}

	eng, ok := s.lookupEngine(tid)
	if !ok {
		return nil, nil
	}

	if err := s.answerLocally(ctx, rpcOpSeries, signal.Metric, tid, eng, start, end); err != nil {
		return nil, err
	}

	return eng.Series(ctx, metricSeriesRequest(tid, matchers, start, end))
}

// AggregateMetrics returns a per-series aggregate (count/sum/min/max — enough for avg) of one
// tenant's metric series over the request window. An embedder's PromQL engine can use it to
// evaluate `*_over_time` cheaply.
//
// Single-node it is the storage-side **pushdown**: with [WithAggregateStats] a range-covering
// aggregate is answered from precomputed per-part stats without decoding the value column (one row
// per series instead of every sample), else by decoding. In **cluster** mode it gathers across the
// tenant's shards through the owner-aware read fan-out and folds at the coordinator — correct across
// all shards, though it transfers raw samples rather than pushing the aggregate to each node (a
// compact per-node aggregate RPC is a planned optimization).
func (s *Storage) AggregateMetrics(ctx context.Context, t signal.TenantID, r fetch.Request) (map[signal.SeriesID]engine.SeriesAgg, error) {
	if s.closed.Load() {
		return map[signal.SeriesID]engine.SeriesAgg{}, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if s.cluster != nil {
		ctx = s.snapshotRead(ctx, signal.Metric, []signal.TenantID{s.normalizeTenant(tenantOfShard(t))})
	}
	r = s.clampRead(ctx, signal.Metric, t, r)
	if r.Start > r.End {
		return map[signal.SeriesID]engine.SeriesAgg{}, nil
	}

	if s.cluster != nil {
		bucketed, err := s.clusterAggregateFor(ctx, t, r, 0) // step 0 ⇒ one whole-range bucket per series
		if err != nil {
			return nil, err
		}

		out := make(map[signal.SeriesID]engine.SeriesAgg, len(bucketed))
		for id, buckets := range bucketed {
			if len(buckets) > 0 {
				out[id] = buckets[0].SeriesAgg
			}
		}

		return out, nil
	}

	tid := s.normalizeTenant(t)

	eng, ok := s.lookupEngine(tid)
	if !ok {
		return map[signal.SeriesID]engine.SeriesAgg{}, nil
	}

	if err := s.answerLocally(ctx, rpcOpRead, signal.Metric, tid, eng, r.Start, r.End); err != nil {
		return nil, err
	}

	return eng.AggregateRange(ctx, r)
}

// SeriesAggregate pairs a series identity with its whole-range [engine.SeriesAgg]: the labeled
// form of [Storage.AggregateMetrics]. It is computed from the per-part stats sidecar where the plan
// is pushdown-safe, so a range-covering aggregate costs ~one row per series rather than a decode of
// every sample — and because the identity rides along, an embedder can render the result as a
// PromQL vector (labels + value) without a second, value-decoding fetch.
type SeriesAggregate struct {
	engine.SeriesAgg

	Series signal.Series
}

// AggregateMetricsNamed is the labeled form of [Storage.AggregateMetrics]: it returns each matching
// series' identity alongside its whole-range aggregate (count/sum/min/max — enough for avg). Use it
// when the caller needs to render the result with labels (e.g. an embedder's PromQL
// `*_over_time` pushdown); use [Storage.AggregateMetrics] when only the aggregate is needed. Series
// with no sample in the window are omitted.
func (s *Storage) AggregateMetricsNamed(ctx context.Context, t signal.TenantID, r fetch.Request) ([]SeriesAggregate, error) {
	named, err := s.AggregateMetricsStepNamed(ctx, t, r, 0) // step 0 ⇒ one whole-range bucket per series
	if err != nil {
		return nil, err
	}

	out := make([]SeriesAggregate, 0, len(named))
	for i := range named {
		na := &named[i]
		if len(na.Buckets) == 0 { // SeriesAgg.Rows == 0; omitted upstream, defended anyway.
			continue
		}

		out = append(out, SeriesAggregate{Series: na.Series, SeriesAgg: na.Buckets[0].SeriesAgg})
	}

	return out, nil
}

// AggregateMetricsStepNamed is the stepped form of [Storage.AggregateMetricsNamed]: for each
// matching series it returns *every* step-aligned bucket in the request window in one call, rather
// than one aggregate over the whole range. It is the series-major shape a step-grid query engine
// wants — a range of N steps over S series costs one call, not N — and the result arrives already
// grouped by series, so a PromQL range evaluation needs no window-major pivot (which would hold
// O(series × steps) results resident until the last window lands).
//
// Buckets align to the absolute grid (multiples of step), so a range's bucketing is independent of
// when it runs, and each series' buckets are sorted ascending by Start. step ≤ 0 collapses to a
// single whole-range bucket, which is what [Storage.AggregateMetricsNamed] asks for. Series with no
// sample in the window are omitted, as are empty buckets.
//
// Buckets are disjoint: each sample lands in exactly one. That covers `<fn>_over_time(m[W])` at a
// step of W and every recording rule shaped like it; a range vector wider than the step (windows
// that overlap) is not this call.
//
// The sidecar pushdown of [Storage.AggregateMetrics] still applies per bucket: on a pushdown-safe
// plan a part that falls wholly inside one bucket folds from its precomputed stats with no
// value-column decode. In cluster mode each shard's owner buckets locally and ships compact
// per-series buckets, which the coordinator re-filters and unions.
func (s *Storage) AggregateMetricsStepNamed(
	ctx context.Context, t signal.TenantID, r fetch.Request, step int64,
) ([]engine.NamedAgg, error) {
	return metricAggregateRead(ctx, s, t, r,
		func(ctx context.Context, t signal.TenantID, r fetch.Request) ([]engine.NamedAgg, error) {
			return s.clusterAggregateNamedFor(ctx, t, r, step)
		},
		func(ctx context.Context, eng *engine.Engine, r fetch.Request) ([]engine.NamedAgg, error) {
			return eng.AggregateStepNamed(ctx, r, step)
		},
	)
}

// AggregateMetricsWindowNamed is the *overlapping* form of [Storage.AggregateMetricsStepNamed]: it
// evaluates a range-vector at every step-aligned timestamp t over the half-open window (t-window, t],
// where window may be many steps wide. That is the shape `<fn>_over_time(m[1h])` plotted at a 5m
// step needs — a 12x overlap, where each raw sample belongs to twelve consecutive windows and the
// disjoint buckets of AggregateMetricsStepNamed cannot express the answer.
//
// It costs one call per series-set, not one per evaluation point, and the work is proportional to
// the data in the request window rather than to the overlap factor: samples fold once into disjoint
// step-wide buckets (the sidecar pushdown still applies) and a sliding accumulator produces every
// window from them in a single pass per series.
//
// Windows align to the grid spec.Anchor pins (End ≡ Anchor mod Step) and are sorted ascending by End;
// empty windows and series with no sample are omitted. A sample exactly at End-window is excluded,
// one exactly at End included. Only windows ending within [r.Start, r.End] are returned and each
// sees only the fetched data, so a caller wanting complete windows from its first evaluation point
// must fetch a window's worth of lead-in before it, as a PromQL engine does. spec.Window ≤ 0 means
// no overlap; spec.Step must be > 0; spec.Anchor pins the evaluation grid (a PromQL range query is
// anchored at its start, not at a multiple of the step).
//
// In cluster mode each shard's owner slides its own windows and ships them, and the coordinator
// re-filters and unions — so only aggregates cross the wire, as with the stepped form.
func (s *Storage) AggregateMetricsWindowNamed(
	ctx context.Context, t signal.TenantID, r fetch.Request, spec engine.WindowSpec,
) ([]engine.NamedWindowAgg, error) {
	if s.closed.Load() {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := spec.Validate(); err != nil {
		return nil, err
	}

	return metricAggregateRead(ctx, s, t, r,
		func(ctx context.Context, t signal.TenantID, r fetch.Request) ([]engine.NamedWindowAgg, error) {
			return s.clusterAggregateWindowNamedFor(ctx, t, r, spec)
		},
		func(ctx context.Context, eng *engine.Engine, r fetch.Request) ([]engine.NamedWindowAgg, error) {
			return eng.AggregateWindowNamed(ctx, r, spec)
		},
	)
}

// seedFetcher is the outermost read wrapper: it installs the injected logger as the zctx base so
// every downstream fetcher (fan-out, remote, engine) can log a trace-correlated line, and emits one
// Debug at the query boundary. It does not touch the request.
type seedFetcher struct {
	inner fetch.Fetcher
	obs   *obs.Obs
	// maxQueryBytes seeds a per-fetch budget when the caller installed none. An embedder that wants
	// one budget across a whole query — a PromQL request and every selector under it — installs it
	// at the request boundary with [readbudget.With] and that one wins.
	maxQueryBytes int64
	signal        string
}

func (f seedFetcher) Fetch(ctx context.Context, r fetch.Request) (fetch.Iterator, error) {
	ctx = withReadBudget(f.obs.Base(ctx), f.maxQueryBytes)
	f.obs.Logger(ctx).Debug("query fetch",
		zap.String("signal", f.signal), zap.Int("matchers", len(r.Matchers)),
		zap.Int64("start", r.Start), zap.Int64("end", r.End))

	return f.inner.Fetch(ctx, r)
}

// TryFetch preserves the outer read budget and declines unsupported routing/decorator paths.
func (f seedFetcher) TryFetch(ctx context.Context, r fetch.Request) (fetch.Iterator, error) {
	inner, ok := f.inner.(fetch.TryFetcher)
	if !ok {
		return nil, fetch.ErrTryUnsupported
	}
	ctx = withReadBudget(f.obs.Base(ctx), f.maxQueryBytes)
	return inner.TryFetch(ctx, r)
}

// Unwrap exposes the decorated fetcher so [fetch.CounterOf] can reach the engine's Count through
// the seed layer (which only adds observability) for the count() pushdown.
func (f seedFetcher) Unwrap() fetch.Fetcher { return f.inner }

// engineCloser is the Close surface both engine types share, so [Storage.Close] drains them all
// through one loop.
type engineCloser interface {
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
	CloseWAL() error
}

// flushOwned flushes every engine whose shard this node still holds the claim on, returning the first
// failure while still flushing the rest. An engine it does not own refuses the flush before writing
// anything, so it is skipped without an error. A failure has to reach Close's caller: it is the only
// flush this node may make, since the engines' own final flush runs after the claims are gone.
func (s *Storage) flushOwned(ctx context.Context) error {
	var firstErr error

	for _, eng := range s.allEngines() {
		if err := eng.Flush(ctx); err != nil && !errors.Is(err, bucketindex.ErrSuperseded) && firstErr == nil {
			firstErr = errors.Wrap(err, "flush before leaving the cluster")
		}
	}

	return firstErr
}

// closeEngines drains every tenant engine's head to a durable part and closes its WAL, returning
// the first error while still closing the rest.
func (s *Storage) closeEngines(ctx context.Context) error {
	var firstErr error

	for _, eng := range s.allEngines() {
		if err := eng.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// releaseWALs releases WALs and readers without flushing, for failed Open or read-only Close.
func (s *Storage) releaseWALs() {
	for _, eng := range s.allEngines() {
		_ = eng.CloseWAL()
	}
}

func (s *Storage) allEngines() []engineCloser {
	all := make([]engineCloser, 0,
		len(s.engineSnapshot())+len(s.logEngineSnapshot())+len(s.traceEngineSnapshot())+len(s.profileEngineSnapshot())+
			len(s.exemplarEngineSnapshot()))

	for _, eng := range s.engineSnapshot() {
		all = append(all, eng)
	}

	for _, eng := range s.logEngineSnapshot() {
		all = append(all, eng)
	}

	for _, eng := range s.traceEngineSnapshot() {
		all = append(all, eng)
	}

	for _, eng := range s.profileEngineSnapshot() {
		all = append(all, eng)
	}

	for _, eng := range s.exemplarEngineSnapshot() {
		all = append(all, eng)
	}

	return all
}

// baseFetcher builds the unwrapped read seam for the tenant set: owner-aware per tenant in
// cluster mode, otherwise the local engines (or a cross-tenant snapshot when none are named).
func (s *Storage) baseFetcher(tenants []signal.TenantID) (fetch.Fetcher, []signal.TenantID) {
	var bound []signal.TenantID
	// In cluster mode a named tenant is served owner-aware (local if owned, else fanned out to
	// an owner). Without named tenants we fall back to a local cross-tenant snapshot.
	if s.cluster != nil && len(tenants) > 0 {
		fetchers := make([]fetch.Fetcher, 0, len(tenants))
		for _, t := range tenants {
			fetchers = append(fetchers, s.retainedFetcher(signal.Metric, t, s.clusterFetcherFor(t)))
			bound = append(bound, t)
		}

		return fetch.Merge(fetchers...), bound
	}

	var fetchers []fetch.Fetcher

	if len(tenants) == 0 {
		for tid, eng := range s.engineSnapshotByTenant() {
			fetchers = append(fetchers, s.retainedFetcher(signal.Metric, tid, s.gapGuarded(signal.Metric, tid, eng, nil)))
			bound = append(bound, tid)
		}
	} else {
		for _, t := range tenants {
			tid := s.normalizeTenant(t)
			if e, ok := s.lookupEngine(tid); ok {
				fetchers = append(fetchers, s.retainedFetcher(signal.Metric, tid, s.gapGuarded(signal.Metric, tid, e, nil)))
				bound = append(bound, tid)
			}
		}
	}

	return fetch.Merge(fetchers...), bound
}

// scaleWrap decorates the base fetcher with the configured query/scale layers. The cache (when
// enabled and the query names an explicit tenant set) sits inside a scope-stamping wrapper so
// its keys carry the tenant set and never collide across scopes; split-by-interval (when
// enabled) wraps the outside, so each aligned sub-window is cached independently.
func (s *Storage) scaleWrap(f fetch.Fetcher, tenants []signal.TenantID) fetch.Fetcher {
	if s.queryCache != nil && len(tenants) > 0 {
		cached := scale.CacheFetcher{Inner: f, Cache: s.queryCache, Freshness: s.opts.QueryCacheFreshness}
		normalized := make([]signal.TenantID, len(tenants))
		for i, t := range tenants {
			normalized[i] = s.normalizeTenant(tenantOfShard(t))
		}
		f = scopedFetcher{inner: cached, scope: s.tenantScope(tenants), retention: &retentionCache{store: s, tenants: normalized, uncached: f}}
	}

	if s.opts.QuerySplitInterval > 0 {
		f = scale.SplitFetcher{Inner: f, Interval: s.opts.QuerySplitInterval}
	}

	return f
}

// tenantScope is a stable token identifying a tenant set, used to namespace cache entries so a
// query over {a,b} never reads a cached result for {c}. Order-independent (sorted) so the token
// is the same regardless of argument order.
func (s *Storage) tenantScope(tenants []signal.TenantID) signal.TenantID {
	norm := make([]string, len(tenants))
	for i, t := range tenants {
		norm[i] = string(s.normalizeTenant(t))
	}

	sort.Strings(norm)

	return signal.TenantID(strings.Join(norm, "\x00"))
}

// scopedFetcher stamps a stable tenant-scope token onto each request before delegating, so a
// downstream [scale.CacheFetcher] keys on the tenant set the fetcher was built for (the merge
// children ignore Request.Tenant, so overwriting it does not affect the actual fetch).
type scopedFetcher struct {
	inner     fetch.Fetcher
	scope     signal.TenantID
	retention *retentionCache
}

func (f scopedFetcher) Fetch(ctx context.Context, r fetch.Request) (fetch.Iterator, error) {
	r.Tenant = f.scope
	if f.retention != nil {
		var clipped bool
		ctx, clipped = f.retention.snapshot(ctx, r.Start)
		if clipped {
			return f.retention.uncached.Fetch(ctx, r)
		}
	}

	return f.inner.Fetch(ctx, r)
}

// Unwrap exposes the decorated fetcher so [fetch.CounterOf] can reach the engine's Count through
// the tenant-scoping layer for the count() pushdown.
func (f scopedFetcher) Unwrap() fetch.Fetcher { return f.inner }

// lookupEngine returns the tenant's engine if it exists, without creating one (reads must not
// materialize empty engines for unknown tenants).
func (s *Storage) lookupEngine(tid signal.TenantID) (*engine.Engine, bool) {
	s.tmu.Lock()
	defer s.tmu.Unlock()

	e, ok := s.tenants[tid]

	return e, ok
}

// defaultTenant is the tenant id used when no routing callback is configured or a callback
// returns the empty id.
const defaultTenant signal.TenantID = "default"

// tenantFor derives a record's tenant from its resource and scope via the configured
// callback, defaulting to [defaultTenant].
func (s *Storage) tenantFor(r signal.Resource, sc signal.Scope) signal.TenantID {
	if s.opts.Tenant != nil {
		if tid := s.opts.Tenant(r, sc); tid != "" {
			return tid
		}
	}

	return defaultTenant
}

func (s *Storage) normalizeTenant(t signal.TenantID) signal.TenantID {
	if t == "" {
		return defaultTenant
	}

	return t
}

// metricsPrefix is the per-tenant key prefix under which a tenant's metric parts and indexes
// live. It must match the prefix engineFor builds.
const metricsPrefix = "/metrics"

// recover reconstructs each tenant's engine from a durable backend — the flushed parts and
// the identity index (the object-store-native, stateless read path) — so a fresh process
// serves data written by a previous one. It is a no-op for an ephemeral backend (a new
// process starts with an empty store). Tenants are discovered by their bucket-index objects.
//
// It then replays each per-tenant WAL ([Storage.recoverWAL]) to restore the *unflushed* head a
// crash would otherwise lose.
func (s *Storage) recover(ctx context.Context) error {
	if s.backend.IsEphemeral() {
		return nil
	}

	if s.opts.Cluster != nil && s.opts.Cluster.PrivateBackend && s.Uses64BitMetricSeriesIDs() && !s.opts.ReadOnly {
		repair := &recoveryDescriptorRepair{storage: s}
		defer repair.close(ctx)
		ctx = context.WithValue(ctx, recoveryDescriptorRepairKey{}, repair)
	}
	ctx = s.obs.Base(ctx)
	log := s.obs.Logger(ctx)
	log.Debug("recovery: scanning backend for flushed parts")

	keys, err := s.backend.List(ctx, "")
	if err != nil {
		return errors.Wrap(err, "list backend for recovery")
	}

	// load creates an engine (propagating a creation error) and loads its flushed parts. A cluster
	// node holds no compaction claim yet, so a part it cannot read is not committed as a want here:
	// only an owner writes one, and the first owned commit carries it ([engine.Engine.LoadPartsUnclaimed]).
	// A read-only store additionally sweeps nothing ([engine.Engine.LoadPartsReadOnly]) — the sweep
	// is the one backend mutation that would otherwise happen before any caller could decline it.
	load := func(e partLoader, err error) error {
		if err != nil {
			return err
		}

		return s.loadRecoveredParts(ctx, e)
	}

	metricSuffix := metricsPrefix + "/" + bucketindex.Object
	logSuffix := logsPrefix + "/" + bucketindex.Object
	traceSuffix := tracesPrefix + "/" + bucketindex.Object
	profileSuffix := profilesPrefix + "/" + bucketindex.Object
	exemplarSuffix := exemplarsPrefix + "/" + bucketindex.Object

	for _, k := range keys {
		if prefix, ok := strings.CutSuffix(k, "/"+bucketindex.Object); ok {
			if tid, _, ok := splitEnginePrefix(prefix); ok && s.skipReserved(ctx, tid, prefix, reservedSourceRecovery) {
				continue
			}
		}

		switch {
		case strings.HasSuffix(k, metricSuffix):
			tid := signal.TenantID(strings.TrimSuffix(k, metricSuffix))
			if err := s.recoverMetricParts(ctx, tid); err != nil {
				return errors.Wrapf(err, "recover metrics tenant %q", tid)
			}
		case strings.HasSuffix(k, logSuffix):
			tid := signal.TenantID(strings.TrimSuffix(k, logSuffix))
			if err := load(s.logEngineFor(tid)); err != nil {
				return errors.Wrapf(err, "recover logs tenant %q", tid)
			}
		case strings.HasSuffix(k, traceSuffix):
			tid := signal.TenantID(strings.TrimSuffix(k, traceSuffix))
			if err := load(s.traceEngineFor(tid)); err != nil {
				return errors.Wrapf(err, "recover traces tenant %q", tid)
			}
		case strings.HasSuffix(k, profileSuffix):
			tid := signal.TenantID(strings.TrimSuffix(k, profileSuffix))
			if err := load(s.profileEngineFor(tid)); err != nil {
				return errors.Wrapf(err, "recover profiles tenant %q", tid)
			}
		case strings.HasSuffix(k, exemplarSuffix):
			tid := signal.TenantID(strings.TrimSuffix(k, exemplarSuffix))
			if err := load(s.exemplarEngineFor(tid)); err != nil {
				return errors.Wrapf(err, "recover exemplars tenant %q", tid)
			}
		}
	}

	log.Debug("recovery: parts loaded, replaying WAL", zap.Int("backend_keys", len(keys)))

	return s.recoverWAL(ctx)
}

// partLoader is the LoadParts surface shared by both engine types, so recovery can load a freshly
// created engine's flushed parts uniformly.
type partLoader interface {
	LoadParts(ctx context.Context) error
	LoadPartsUnclaimed(ctx context.Context) error
	LoadPartsReadOnly(ctx context.Context) error
}

// recoverWAL replays each per-tenant WAL directory under [Options.WALDir] into its engine, restoring
// the unflushed head a crash would otherwise lose. The directory layout mirrors the engine prefixes
// ({WALDir}/{tenant}/{signal}); creating the engine (via the *EngineFor constructors) re-attaches a
// fresh resumed WAL before replay. A disabled, unset or absent WAL directory is skipped.
func (s *Storage) recoverWAL(ctx context.Context) error {
	if !s.opts.walEnabled() {
		return nil
	}

	if _, err := os.Stat(s.opts.WALDir); os.IsNotExist(err) {
		return nil
	}

	return filepath.WalkDir(s.opts.WALDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !d.IsDir() {
			return nil
		}

		replay, ok := s.walReplayerFor(d.Name())
		if !ok {
			return nil // a tenant dir or the root, not a signal leaf
		}

		switch has, herr := dirHasSegments(path); {
		case herr != nil:
			return herr
		case !has:
			return nil
		}

		rel, err := filepath.Rel(s.opts.WALDir, filepath.Dir(path))
		if err != nil {
			return err
		}

		tid := signal.TenantID(filepath.ToSlash(rel))
		if s.skipReserved(ctx, tid, path, reservedSourceWAL) {
			return nil
		}

		// A damaged segment does not fail this: the engines salvage it, counting each skipped region.
		return replay(ctx, tid, path)
	})
}

// walReplayerFor maps a WAL leaf-directory name (a signal) to a function that creates that signal's
// engine for the tenant and replays the directory into it.
func (s *Storage) walReplayerFor(name string) (func(context.Context, signal.TenantID, string) error, bool) {
	switch "/" + name {
	case metricsPrefix:
		return func(ctx context.Context, tid signal.TenantID, dir string) error {
			e, err := s.metricEngineFor(ctx, tid)
			if err != nil {
				return err
			}

			return e.Replay(ctx, dir)
		}, true
	case logsPrefix:
		return func(ctx context.Context, tid signal.TenantID, dir string) error {
			e, err := s.logEngineFor(tid)
			if err != nil {
				return err
			}

			return e.Replay(ctx, dir)
		}, true
	case tracesPrefix:
		return func(ctx context.Context, tid signal.TenantID, dir string) error {
			e, err := s.traceEngineFor(tid)
			if err != nil {
				return err
			}

			return e.Replay(ctx, dir)
		}, true
	case profilesPrefix:
		return func(ctx context.Context, tid signal.TenantID, dir string) error {
			e, err := s.profileEngineFor(tid)
			if err != nil {
				return err
			}

			return e.Replay(ctx, dir)
		}, true
	case exemplarsPrefix:
		return func(ctx context.Context, tid signal.TenantID, dir string) error {
			e, err := s.exemplarEngineFor(tid)
			if err != nil {
				return err
			}

			return e.Replay(ctx, dir)
		}, true
	default:
		return nil, false
	}
}

// dirHasSegments reports whether dir contains any WAL segment file.
func dirHasSegments(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}

	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".wal") {
			return true, nil
		}
	}

	return false, nil
}

// metricEngineFor returns the engine for a tenant, creating it (with a WAL when [Options.WALDir] is set)
// on first use.
func (s *Storage) metricEngineFor(ctx context.Context, tid signal.TenantID) (*engine.Engine, error) {
	s.tmu.Lock()
	defer s.tmu.Unlock()

	if e := s.tenants[tid]; e != nil {
		return e, nil
	}

	prefix := string(s.normalizeTenant(tid)) + metricsPrefix
	if err := checkEnginePrefix(prefix); err != nil {
		return nil, err
	}

	loadPrivate := s.cluster != nil && s.cluster.private && !s.opts.ReadOnly
	if loadPrivate {
		key := prefix + "/" + bucketindex.Object
		if _, err := backend.SizeOf(ctx, s.backend, key); errors.Is(err, backend.ErrNotExist) {
			// A gained owner can first see a shard via replication. Mirror before choosing
			// a fresh layout, so an existing inline shard keeps its persisted format.
			if _, err := s.syncPartsStatus(ctx, tid, metricsPrefix, true); err != nil {
				return nil, errors.Wrap(err, "mirror private metric catalog before opening")
			}
		} else if err != nil {
			return nil, errors.Wrap(err, "probe private metric catalog")
		}
	}
	be := s.backendFor(tid)
	diskSeries, separateSeries, err := s.selectMetricSeriesLayout(ctx, be, prefix)
	if err != nil {
		return nil, err
	}
	if err := s.opts.validateMetricCatalog(diskSeries, separateSeries); err != nil {
		return nil, err
	}

	w, err := s.walFor(prefix)
	if err != nil {
		return nil, err
	}

	limits := s.tenant.Resolve(s.normalizeTenant(tenantOfShard(tid))).Limits

	_, fileBacked := backend.DirOf(be)

	cfg := engine.Config{
		Tenant:           string(tenantOfShard(tid)),
		OOOWindow:        s.opts.OOOWindow,
		Backend:          be,
		Prefix:           prefix,
		Term:             s.termFor(tid),
		WriterID:         s.writerID(),
		WAL:              w,
		Obs:              s.obs,
		DecodeCacheBytes: s.opts.DecodeCacheBytes,
		// One budget for every tenant engine, so the decode-admission cap bounds the process-wide
		// in-flight decoded bytes instead of multiplying per tenant. nil ⇒ unlimited.
		DecodeBudget:              s.decodeBudget,
		AggregateStats:            s.opts.AggregateStats,
		MetricFloatGroups:         s.opts.MetricFloatGroups,
		MetricSeriesChunks:        separateSeries || s.opts.MetricSeriesChunks,
		DiskSeries:                diskSeries,
		AsyncPressureFlush:        s.opts.MetricAsyncPressureFlush,
		PressureGenerations:       s.opts.MetricPressureGenerations,
		SeparateSeries:            separateSeries,
		MetricSeriesReferences:    s.opts.MetricSeriesReferences,
		SharedSeriesBackend:       separateSeries && s.opts.Cluster != nil && !s.opts.Cluster.PrivateBackend,
		PrivateSeriesBackend:      separateSeries && s.opts.Cluster != nil && s.opts.Cluster.PrivateBackend,
		PrivateCatalogWAL:         separateSeries && s.opts.Cluster != nil && s.opts.Cluster.PrivateBackend && !s.opts.ReadOnly,
		ReplicaBatchCoverage:      separateSeries && s.opts.Cluster != nil && s.opts.Cluster.PrivateBackend && s.Uses64BitMetricSeriesIDs(),
		RepairSeriesRoot:          s.descriptorRepairerFor(tid, prefix),
		PackedWAL:                 s.opts.MetricPackedWAL,
		ResidentHeadBytes:         s.opts.MetricResidentHeadBytes,
		HeadRotationBytes:         s.opts.MetricHeadRotationBytes,
		RetainedHeadIdentityBytes: s.opts.MetricRetainedHeadIdentityBytes,
		SeriesCacheBytes:          s.opts.MetricSeriesCacheBytes,
		// MaxPartBytes caps each flushed part; resolved from the tenant's policy, falling back to
		// defaultMaxPartBytes when the policy leaves it unset. It is an operational/structural cap
		// fixed at engine creation (unlike the per-write admission limits).
		MaxPartBytes: partSizeOrDefault(limits.MaxPartSize),
		// Left at the policy's zero, the engine derives the merge cap from free space, so part size —
		// and the part count a query opens — tracks the deployment rather than a constant.
		MergeCeilingBytes: limits.MaxMergePartSize,
		MergeConcurrency:  s.mergeConcurrency,
		MergeAdmission:    s.admitMerge,
		MergeMemoryBytes:  s.mergeMemoryBytes(),
		FlushMemoryBytes:  s.metricFlushMemoryBytes(),
		FlushAdmission:    s.flushAdmission(),
		TryFlushAdmission: s.tryFlushAdmission(),
		MinFreeBytes:      s.opts.MinFreeBytes,
		MinFreeInodes:     s.opts.MinFreeInodes,
		OrphanGrace:       s.opts.OrphanGrace,
		Repair:            s.metricRepairerFor(tid, prefix),
	}
	cfg.RelaxRawMergeDuplicateOrder = fileBacked && s.opts.Cluster == nil &&
		s.opts.MetricCompactionDuplicatePolicy != MetricCompactionDuplicateLastWriteWins
	autoHead := cfg.DiskSeries && s.metricHeadBudget > 0
	if autoHead {
		s.metricHeadEngines.Add(1)
		cfg.ResidentHeadTarget = s.metricHeadTarget
	}
	s.opts.applyMetricIngestionDefaults(&cfg)
	e := engine.New(cfg)
	if err := s.loadNewMetricEngine(ctx, e, tid, loadPrivate); err != nil {
		if autoHead {
			s.metricHeadEngines.Add(-1)
		}
		//nolint:contextcheck // Releasing this WAL handle performs no context-dependent work.
		return nil, errors.Join(err, e.CloseWAL())
	}
	s.tenants[tid] = e

	return e, nil
}

func (s *Storage) recoverMetricParts(ctx context.Context, tid signal.TenantID) error {
	e, err := s.metricEngineFor(ctx, tid)
	if err != nil || s.Uses64BitMetricSeriesIDs() {
		return err
	}
	return s.loadRecoveredParts(ctx, e)
}

func (s *Storage) loadNewMetricEngine(ctx context.Context, e *engine.Engine, tid signal.TenantID,
	private bool,
) error {
	switch {
	case private:
		if err := e.LoadPartsUnclaimed(ctx); err != nil {
			return err
		}
		if e.PartCount() > 0 {
			s.noteReadGap(signal.Metric, tid, metricPartsMax(e))
		}
	case s.Uses64BitMetricSeriesIDs():
		// Loading verifies the layout and publishes the marker on fresh standalone stores.
		return s.loadRecoveredParts(ctx, e)
	}
	return nil
}

// metricHeadTarget leaves space for every possible local shard of the first tenant.
func (s *Storage) metricHeadTarget() int64 {
	shards := int64(cluster.ShardCount(s.opts.Cluster.ShardsPerTenant))
	engines := max(shards, s.metricHeadEngines.Load())
	return max(s.metricHeadBudget/engines, 1)
}

// walFor returns a per-engine durable WAL writer rooted at [Options.WALDir]/prefix, or a nil writer
// when logging is disabled or unconfigured. Flushed parts are still recovered from the backend.
// A configured WAL directory is created on first use and resumed on restart (see [wal.Create]).
//
//nolint:nilnil // a nil writer is the documented "no WAL configured" sentinel, checked by the engine
func (s *Storage) walFor(prefix string) (*wal.SegmentWriter, error) {
	if !s.opts.walEnabled() || s.backend.IsEphemeral() {
		return nil, nil
	}

	w, err := wal.Create(filepath.Join(s.opts.WALDir, filepath.FromSlash(prefix)), 0)
	if err != nil {
		return nil, errors.Wrapf(err, "create wal for %q", prefix)
	}

	if s.opts.WALSync == WALSyncAlways {
		w.SetSync(true)
	}

	if s.opts.MeterProvider != nil {
		w.SetObs(s.obs.WAL)
	}

	w.SetLogger(s.obs.Log)

	return w, nil
}

// engineOps is one engine's maintenance callbacks, bound by the caller that holds the engine.
type engineOps struct {
	flush, merge, refresh func() error
	mergeSlots            chan struct{}
	// reload retries a fenced engine's failed index load, a no-op otherwise. An owner reloads only
	// after a backfill, so without it one failed load would refuse its commits for good.
	reload func() error
	adopt  func([]bucketindex.Want)
	// ecParts is passed unevaluated: the EC callees run it past their scheme guard, so a tenant
	// without EC never pays for the parts snapshot.
	ecParts func() []ecPartRef
}

// maintainOneEngine flushes then merges one engine, unless this node is a non-owning replica for
// its shard (then it only syncs and refreshes). merge is signal-specific: metrics carry
// downsampling (engine.MergeWith), the record signals carry retention only.
//
// With a private (per-node) backend, flushed parts are not visible through a shared store, so the
// replica first mirrors the owner's backend objects (partsync) and then refreshes from its own
// backend; the owner backfills strictly-newer peer parts before compacting, so a newly-gained owner
// never restarts a shard's part sequence from scratch.
func (s *Storage) maintainOneEngine(
	ctx context.Context, tid signal.TenantID, signalPrefix string,
	owned map[signal.TenantID]struct{}, ops engineOps,
) {
	if ctx.Err() != nil {
		return
	}
	enginePrefix := string(s.normalizeTenant(tid)) + signalPrefix

	if owned != nil {
		if _, ok := owned[tid]; !ok {
			// A replica, not the compaction owner: pull the owner's flushed parts and trim the
			// head to the unflushed window, bounding memory.
			s.syncWants(ctx, tid, signalPrefix, false, ops.adopt)
			s.refreshOrLog(ctx, "replica refresh failed", enginePrefix, ops.refresh)
			// Rebuild this node's erasure-coded shard slot if a membership change left it
			// missing (a no-op when not an EC owner or the shard is already present).
			s.repairEcShards(ctx, tid, ops.ecParts)

			return
		}
	}

	if s.syncWants(ctx, tid, signalPrefix, true, ops.adopt) {
		// Backfilled parts from a peer (this node just gained the shard): reload them before
		// flushing so the part sequence advances past the synced parts.
		s.refreshOrLog(ctx, "backfill refresh failed", enginePrefix, ops.refresh)
	}

	s.refreshOrLog(ctx, "fenced index reload failed", enginePrefix, ops.reload)

	if ctx.Err() != nil {
		return
	}
	_ = ops.flush()
	if ctx.Err() != nil {
		return
	}
	tryMaintenanceMerge(ops.mergeSlots, ops.merge)
	if ctx.Err() != nil {
		return
	}

	// Erasure-code the tenant's now-cold parts (shared-nothing + EC policy only; a no-op
	// otherwise), replacing their full copies with shards, then prune the owner's staged shards
	// once distributed and rebuild this node's slot if a membership change lost it.
	cold := sync.OnceValue(ops.ecParts)
	s.convertColdParts(ctx, tid, cold)
	s.repairEcShards(ctx, tid, cold)

	// Shared-nothing: nudge the shard's secondaries to mirror the freshly flushed/merged parts
	// now instead of on their next tick. Best-effort — pull remains the source of truth, so a lost
	// notify only costs latency.
	s.notifyPeers(ctx, tid, signalPrefix)
}

// runMaintenance drives periodic flushes and merge catch-up until Close stops it.
// The independent pressure worker wakes catch-up after flushing an over-threshold head.
// Per-engine flush ownership serializes the two workers' flushes.
func (s *Storage) runMaintenance(ctx context.Context, interval time.Duration) {
	defer s.wg.Done()
	defer func() {
		s.obs.Logger(ctx).Info("maintenance worker stopped", zap.String("worker", "runMaintenance"), zap.NamedError("context_error", ctx.Err()))
	}()

	t := time.NewTicker(interval)
	defer t.Stop()
	var pending []mergeTask
	preferMerge := false

	for {
		switch nextMaintenanceEvent(s.stopCh, s.mergeWake, t.C, len(pending) > 0, preferMerge) {
		case maintenanceStop:
			return
		case maintenanceTick:
			s.maintainWith(ctx, true)
			pending = refreshMergeTasks(pending, append(s.mergeCatchupTasks(ctx), s.descriptorMergeTasks(ctx)...))
			preferMerge = true
		case maintenanceFlush:
			if len(pending) == 0 {
				pending = s.mergeCatchupTasks(ctx)
			}
			preferMerge = true
		case maintenanceMerge:
			pending = runMergeTasks(pending, s.mergeFanoutLimit())
			preferMerge = false
			if len(pending) == 0 {
				s.recordPartShape(ctx)
			}
		}
	}
}

// headSized is an engine that reports its buffered head bytes ([engine.Engine],
// [recordengine.Engine]), so the write path can hand [Storage.pokeFlush] the engine rather than a
// measurement it would have to take on every batch.
type headSized interface{ HeadBytes() int64 }

// pokeFlush signals the maintenance loop that eng's head may have reached the flush threshold.
// Called from the write path after an append; non-blocking, so ingestion never waits on the loop (a
// poke already queued covers this one). When the size trigger is off or there is no loop it returns
// on a nil check, without measuring the head — the write path must not pay for a disabled trigger.
func (s *Storage) pokeFlush(eng headSized) {
	if s.flushWake == nil || eng.HeadBytes() < s.opts.flushThresholdBytes() {
		return
	}

	select {
	case s.flushWake <- struct{}{}:
	default:
	}
}

// flushPressured flushes every engine whose head has reached [Options.FlushThresholdBytes] and
// whose shard this node holds the compaction claim on, and nothing else. Engines are independent
// shards, so the flushes fan out under the same bound as the maintenance cycle.
//
// Memory relief never overrides ownership: a replica's head is trimmed by the refresh path, and a
// fenced node holds its head until it can prove the shard is its own again ([Storage.claimsShard]).
// Flushing either forks the shard's part sequence.
func (s *Storage) flushPressured(ctx context.Context) {
	ctx = obs.WithFlushTrigger(s.obs.Base(ctx), "size")
	threshold := s.opts.flushThresholdBytes()

	var flushes []func()

	collect := func(tid signal.TenantID, head int64, flush func(context.Context) error) {
		if head < threshold || !s.claimsShard(tid) {
			return
		}

		flushes = append(flushes, func() { _ = flush(ctx) })
	}

	for tid, eng := range s.engineSnapshotByTenant() {
		collect(tid, eng.HeadBytes(), eng.Flush)
	}

	for _, engines := range []map[signal.TenantID]*recordengine.Engine{
		s.logEngineSnapshotByTenant(),
		s.traceEngineSnapshotByTenant(),
		s.profileEngineSnapshotByTenant(),
		s.exemplarEngineSnapshotByTenant(),
	} {
		for tid, eng := range engines {
			collect(tid, eng.HeadBytes(), eng.Flush)
		}
	}

	if len(flushes) == 0 {
		return
	}

	s.maintStats.pressureFlushes.Add(int64(len(flushes)))
	parallel.ForEach(len(flushes), s.maintenanceConcurrency(), func(i int) { flushes[i]() })
}

// runWALSync periodically fsyncs every engine's WAL until Close stops it ([WALSyncInterval] mode).
func (s *Storage) runWALSync(interval time.Duration) {
	defer s.wg.Done()

	ctx := s.obs.Base(context.Background())

	t := time.NewTicker(interval)
	defer t.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-t.C:
			s.syncWALs(ctx)
		}
	}
}

// syncWALs fsyncs every tenant engine's WAL across all signals (background interval sync). A failed
// sync is retried by the next tick and reported through [Storage.recordWALSync].
func (s *Storage) syncWALs(ctx context.Context) {
	// Each engine's WAL is an independent file; fsyncs across engines parallelize. Gather them as a
	// single list and fan out under the same bound as maintenance.
	metrics := s.engineSnapshot()
	logs := s.logEngineSnapshot()
	traces := s.traceEngineSnapshot()
	profiles := s.profileEngineSnapshot()
	exemplars := s.exemplarEngineSnapshot()

	wals := make([]walSyncer, 0, len(metrics)+len(logs)+len(traces)+len(profiles)+len(exemplars))
	for _, e := range metrics {
		wals = append(wals, e)
	}

	for _, e := range logs {
		wals = append(wals, e)
	}

	for _, e := range traces {
		wals = append(wals, e)
	}

	for _, e := range profiles {
		wals = append(wals, e)
	}

	for _, e := range exemplars {
		wals = append(wals, e)
	}

	errs := make([]error, len(wals))
	parallel.ForEach(len(wals), s.maintenanceConcurrency(), func(i int) { errs[i] = wals[i].SyncWAL() })
	s.recordWALSync(ctx, errs)
}

// recordWALSync publishes one sync pass. The log is latched on the transition, not per failure: the
// loop runs every few hundred milliseconds, and a disk that fails every fsync would otherwise bury
// the one line that matters.
func (s *Storage) recordWALSync(ctx context.Context, errs []error) {
	var (
		failed int64
		first  error
	)

	for _, err := range errs {
		if err != nil {
			if first == nil {
				first = err
			}

			failed++
		}
	}

	s.walSync.failures.Add(failed)
	s.obs.WAL.SyncFailed(ctx, failed, failed > 0)

	switch {
	case failed > 0 && !s.walSync.failing.Swap(true):
		s.obs.Logger(ctx).Error("background WAL fsync failing: acknowledged writes are not power-loss durable until it recovers",
			zap.Int64("failed", failed), zap.Int("wals", len(errs)), zap.Error(first))
	case failed == 0 && s.walSync.failing.Swap(false):
		s.obs.Logger(ctx).Info("background WAL fsync recovered")
	}
}

// walSyncer is the subset of an engine the WAL-sync loop needs: both the metric engine and the
// record engine expose SyncWAL, so the loop fans out over them uniformly.
type walSyncer interface{ SyncWAL() error }

// maintain flushes then merges (with retention) every tenant engine once. Errors are
// swallowed: a transient backend failure must not crash the background loop, and the next
// tick retries. In cluster mode only the tenants this node owns (its compaction claims) are
// flushed/merged, so exactly one node writes a tenant's parts to the shared object store.
func (s *Storage) maintain(ctx context.Context) {
	s.maintainWith(ctx, false)
}

func (s *Storage) maintainWith(ctx context.Context, background bool) {
	ctx = s.obs.Base(ctx)

	cycleStart := time.Now()
	s.maintStats.lastStartNano.Store(cycleStart.UnixNano())
	defer func() {
		s.maintStats.lastDurationNano.Store(int64(time.Since(cycleStart)))
		s.maintStats.cycles.Add(1)
	}()

	// A node promoted into an owner set it never held (a spare) has no engine for the tenant,
	// so the engine snapshots below would never surface it: discover and bootstrap such shards
	// first (etcd claims → peer mirror → engine load), then maintain as usual.
	s.bootstrapGainedTenants(ctx)

	metricEngines := s.engineSnapshotByTenant()
	logEngines := s.logEngineSnapshotByTenant()
	traceEngines := s.traceEngineSnapshotByTenant()
	profileEngines := s.profileEngineSnapshotByTenant()
	exemplarEngines := s.exemplarEngineSnapshotByTenant()

	s.obs.Logger(ctx).Debug("maintenance cycle start",
		zap.Int("metric_tenants", len(metricEngines)), zap.Int("log_tenants", len(logEngines)),
		zap.Int("trace_tenants", len(traceEngines)), zap.Int("profile_tenants", len(profileEngines)),
		zap.Int("exemplar_tenants", len(exemplarEngines)))

	// Before the flushes, not after: this is the cycle's high-water mark for everything the heads
	// hold. Published after the drain, the gauges would report a head that is empty by construction
	// on a healthy node and say nothing about how full it got between cycles.
	s.recordHeadShape(ctx)

	// Compaction ownership is per-tenant and shared across signals, so reconcile it once over the
	// union of all signals' tenants (reconciling per-signal would have each release the others'
	// claims). nil ⇒ single-node: own everything.
	tids := make(map[signal.TenantID]struct{},
		len(metricEngines)+len(logEngines)+len(traceEngines)+len(profileEngines)+len(exemplarEngines))
	for tid := range metricEngines {
		tids[tid] = struct{}{}
	}

	for tid := range logEngines {
		tids[tid] = struct{}{}
	}

	for tid := range traceEngines {
		tids[tid] = struct{}{}
	}

	for tid := range profileEngines {
		tids[tid] = struct{}{}
	}

	for tid := range exemplarEngines {
		tids[tid] = struct{}{}
	}

	owned := s.ownedTenants(ctx, tids)

	// Size retention is resolved once per cycle, per tenant, for every signal at once: the cutoffs are
	// read from the backend part sizes of all of a tenant's shards, and the pooled budget
	// (Retention.MaxBytes) still spans signals, so neither can be decided inside a single engine's
	// merge. Empty (and free) unless a tenant sets a byte budget — resolving it reads per-part object
	// sizes from the backend, so it is scoped to the shards this node compacts (a replica applies no
	// cutoff of its own).
	budgeted := tids
	if owned != nil {
		budgeted = owned
	}

	sizeCutoffs, _ := s.measureSizeDecisions(ctx, budgeted)

	var mergeSlots chan struct{}
	if background && s.opts.MergeConcurrency > 0 {
		mergeSlots = make(chan struct{}, s.mergeFanoutLimit())
	}

	// maintainEngine flushes then merges one engine, unless this node is a non-owning replica (then
	// it only refreshes from the shared store). merge is signal-specific: metrics carry downsampling
	// (engine.MergeWith), the record signals carry retention only.
	//
	// With a private (per-node) backend, flushed parts are not visible through a shared store, so
	// the replica first mirrors the owner's backend objects (partsync) and then refreshes from its
	// own backend; the owner backfills strictly-newer peer parts before compacting, so a
	// newly-gained owner never restarts a shard's part sequence from scratch.
	maintainEngine := func(
		tid signal.TenantID, signalPrefix string, flush, merge, refresh, reload func() error,
		adopt func([]bucketindex.Want), ecParts func() []ecPartRef,
	) {
		s.maintainOneEngine(ctx, tid, signalPrefix, owned, engineOps{
			flush: flush, merge: merge, refresh: refresh, reload: reload, adopt: adopt, ecParts: ecParts,
			mergeSlots: mergeSlots,
		})
	}

	// coldParts snapshots an engine's parts as [ecPartRef]s (prefix + max time) for the converter.
	coldMetric := func(eng *engine.Engine) []ecPartRef {
		ps := eng.Parts()
		refs := make([]ecPartRef, len(ps))
		for i, p := range ps {
			refs[i] = ecPartRef{prefix: p.ID, maxTime: p.MaxTime}
		}

		return refs
	}

	// Each engine is an independent shard (per tenant, per signal) with its own lock, so flush/merge
	// across engines parallelizes freely. Build one flat work list and fan out under a bound — a
	// sequential pass would take the sum of every engine's compaction I/O.
	//
	// Deferred engines get an exclusive retry before the pressure-ordered parallel work.
	tasks := make([]maintTask, 0,
		len(metricEngines)+len(logEngines)+len(traceEngines)+len(profileEngines)+len(exemplarEngines))

	// mergeMetrics compacts a metric tenant and then prunes the identities its retention just left
	// without data. The prune belongs to the merge step because that is the only thing that kills an
	// identity, and because it runs on the owned path only — the live set is derived from this node's
	// parts, so a replica mid-sync must not decide what is dead.
	mergeMetrics := func(tid signal.TenantID, eng *engine.Engine) error {
		opts := s.metricMergeOptionsDecision(tid, sizeCutoffs[tid].at(signal.Metric))
		// This loop is the one caller that may skip a merge rather than wait for the memory budget:
		// it runs on a single goroutine shared with flush pressure.
		opts.Background = true

		merge := eng.MergeStep
		if background {
			merge = eng.MergeSamplesStep
		}
		if _, err := merge(ctx, opts); err != nil {
			return err
		}

		_, err := eng.PruneIdentities(ctx)

		return err
	}

	// refreshMetrics reconciles a node's part set with the object store and then prunes the
	// identities the reconcile left without data. A replica reaches identity pruning only here: it
	// never merges, and identity is scoped to its own parts, so adopting a part set that dropped one
	// is exactly when its identities can have died.
	refreshMetrics := func(eng *engine.Engine) error {
		if err := eng.RefreshReplica(ctx); err != nil {
			return err
		}

		_, err := eng.PruneIdentities(ctx)

		return err
	}

	metricFlushCtx := ctx
	if background {
		metricFlushCtx = obs.WithFlushTrigger(ctx, "periodic")
	}
	for tid, eng := range metricEngines {
		tasks = append(tasks, maintTask{pressure: eng.HeadBytes(), deferred: eng.MergeDeferred(), run: func() {
			flush := eng.Flush
			if background {
				cutoff := cycleStart.Add(-time.Duration(s.opts.FlushInterval) / 2)
				flush = func(ctx context.Context) error { return eng.FlushPeriodic(ctx, cutoff, s.cluster == nil) }
			}
			maintainEngine(tid, metricsPrefix, func() error { return flush(metricFlushCtx) },
				func() error { return mergeMetrics(tid, eng) },
				func() error { return refreshMetrics(eng) },
				func() error { return eng.ReloadFenced(ctx) },
				eng.AdoptWants,
				func() []ecPartRef { return coldMetric(eng) })
		}})
	}

	tasks = s.appendRecordMaintTasks(ctx, tasks, logEngines, signal.Log, logsPrefix, owned, sizeCutoffs, mergeSlots)
	tasks = s.appendRecordMaintTasks(ctx, tasks, traceEngines, signal.Trace, tracesPrefix, owned, sizeCutoffs, mergeSlots)
	tasks = s.appendRecordMaintTasks(ctx, tasks, profileEngines, signal.Profile, profilesPrefix, owned, sizeCutoffs, mergeSlots)
	tasks = s.appendRecordMaintTasks(ctx, tasks, exemplarEngines, signal.Exemplar, exemplarsPrefix, owned, sizeCutoffs, mergeSlots)

	s.maintStats.lastTasks.Store(int64(len(tasks)))
	runMaintTasks(tasks, s.maintenanceConcurrency())

	// The pass above is what brings the owner's freshly flushed parts here, so this is where a shard
	// recovered without its head can stop disclaiming reads.
	s.closeCoveredGaps(ctx)

	s.recordPartShape(ctx)
	s.recordMembershipHealth(ctx)
	s.warnSingleShard(ctx)
}

// metricShape is a metric engine's merge shape under the policy its next merge resolves, given the
// tenant's size-retention cutoffs.
func (s *Storage) metricShape(tid signal.TenantID, eng *engine.Engine, size bySignal) engine.MergeShape {
	opts := s.metricMergeOptions(tid, size.at(signal.Metric))
	opts.Background = true
	return eng.MergeShapeWith(opts)
}

// recordShape is [Storage.metricShape] for a record engine.
func (s *Storage) recordShape(
	sig signal.Signal, tid signal.TenantID, eng *recordengine.Engine, size bySignal,
) recordengine.MergeShape {
	return eng.MergeShapeWith(recordengine.MergeOptions{RetainFrom: s.retainFrom(tid, sig, size.at(sig)), Background: true})
}

// recordPartShape publishes the merge selector's view of every engine's parts as gauges, once per
// maintenance cycle — right after the merges, so the numbers describe the set the next cycle will
// look at. It is the durable form of the "why did nothing merge?" diagnostic: an engine whose merge
// backlog never falls while its candidates sit at zero is stuck, which no counter or log line at
// this cadence shows. Summed over tenants, tagged by signal (tenant ids are unbounded; per-tenant
// detail is [Storage.Inspect]).
func (s *Storage) recordPartShape(ctx context.Context) {
	shapes := make(map[signal.Signal]*obs.PartShape, 4)
	var retentionLags [signalCount]float64
	var tenantShapes map[tenantSignal]tenantPartShape
	if s.healthMetrics != nil {
		tenantShapes = make(map[tenantSignal]tenantPartShape)
	}

	// The cycle's merges changed the part set its size cutoffs were resolved for, so they are resolved
	// again (memoized: the next cycle finds them current unless something flushes first).
	tids := make(map[signal.TenantID]struct{})
	for tid := range s.engineSnapshotByTenant() {
		tids[tid] = struct{}{}
	}

	for _, engines := range s.recordEnginesBySignal() {
		for tid := range engines {
			tids[tid] = struct{}{}
		}
	}

	size, failed := s.measureSizeCutoffs(ctx, tids)
	stale := make(map[signal.Signal]bool)

	add := func(tid signal.TenantID, sig signal.Signal, parts, sealed, backlog, candidates, force int, capBytes, bytes int64) {
		sh, ok := shapes[sig]
		if !ok {
			sh = &obs.PartShape{}
			shapes[sig] = sh
		}

		sh.Total += int64(parts)
		sh.Sealed += int64(sealed)
		sh.Backlog += int64(backlog)
		sh.Candidates += int64(candidates)
		sh.ForceCandidates += int64(force)
		sh.Bytes += bytes
		// The cap is a per-engine threshold, not a quantity: the largest in effect is the one that
		// explains the sealed counts, and summing it would be meaningless.
		sh.CapBytes = max(sh.CapBytes, capBytes)
		_, bad := failed[tid]
		addTenantParts(tenantShapes, tenantSignal{tenant: tenantOfShard(tid), signal: sig}, parts, sealed, backlog, candidates, bytes, bad)
	}

	for tid, eng := range s.engineSnapshotByTenant() {
		if _, bad := failed[tid]; bad {
			stale[signal.Metric] = true
		}

		if s.claimsShard(tid) {
			stats := eng.Stats()
			retentionLags[signal.Metric] = max(retentionLags[signal.Metric], retentionLag(stats.RetainFrom, stats.MinTime, stats.Parts))
		}
		m := s.metricShape(tid, eng, size[tid])
		add(tid, signal.Metric, m.Parts, m.Sealed, m.Backlog, m.Candidates, m.ForceCandidates, m.CapBytes, m.Bytes)
	}

	for sig, engines := range s.recordEnginesBySignal() {
		for tid, eng := range engines {
			if _, bad := failed[tid]; bad {
				stale[sig] = true
			}

			if s.claimsShard(tid) {
				stats := eng.Stats()
				retentionLags[sig] = max(retentionLags[sig], retentionLag(stats.RetainFrom, stats.MinTime, stats.Parts))
			}
			m := s.recordShape(sig, tid, eng, size[tid])
			add(tid, sig, m.Parts, m.Sealed, m.Backlog, m.Candidates, m.ForceCandidates, m.CapBytes, m.Bytes)
		}
	}

	if s.healthMetrics != nil {
		s.healthMetrics.parts.Store(&tenantShapes)
	}
	for _, sig := range []signal.Signal{signal.Metric, signal.Log, signal.Trace, signal.Profile, signal.Exemplar} {
		s.obs.Retention.Lag(ctx, sig.String(), retentionLags[sig])
	}
	s.shapeMu.Lock()
	defer s.shapeMu.Unlock()

	if s.lastCandidates == nil {
		s.lastCandidates = make(map[signal.Signal][2]int64)
	}

	// Without part sizes the size cutoff falls back to none, which would publish every size-forced
	// rewrite as gone: the signal keeps the counts it last measured and says they are stale.
	for sig, sh := range shapes {
		if stale[sig] {
			last := s.lastCandidates[sig]
			sh.Candidates, sh.ForceCandidates, sh.Stale = last[0], last[1], true
		} else {
			s.lastCandidates[sig] = [2]int64{sh.Candidates, sh.ForceCandidates}
		}

		s.obs.Parts.Record(ctx, sig.String(), *sh)
	}
}

// recordHeadShape publishes the unflushed side that recordPartShape does not reach: what each
// signal's heads hold and how long they have held it, plus the WAL segments still backing them.
// Nothing else exposes it — a head that stops draining is invisible in the part gauges until a part
// finally appears, which is exactly the case where one never does.
func (s *Storage) recordHeadShape(ctx context.Context) {
	type shape struct {
		bytes, items, series, identity int64
		reusable                       int64
		age                            time.Duration
		walSegments, walBytes          int64
	}

	shapes := make(map[signal.Signal]*shape, 4)

	add := func(sig signal.Signal, bytes, items, series, identity int64, age time.Duration) *shape {
		sh, ok := shapes[sig]
		if !ok {
			sh = &shape{}
			shapes[sig] = sh
		}

		sh.bytes += bytes
		sh.items += items
		sh.series += series
		sh.identity += identity
		// The oldest head is the flush lag: averaging it would let a freshly drained tenant hide
		// the one that is stuck.
		sh.age = max(sh.age, age)

		return sh
	}

	for _, eng := range s.engineSnapshotByTenant() {
		st := eng.Stats()
		sh := add(signal.Metric, st.HeadBytes, st.HeadSamples, st.Series, st.IdentityBytes, st.HeadAge)

		if segments, bytes, _, ok := eng.WALState(); ok {
			sh.walSegments += int64(segments)
			sh.walBytes += bytes
		}
	}

	for sig, engines := range s.recordEnginesBySignal() {
		for _, eng := range engines {
			st := eng.Stats()
			sh := add(sig, st.HeadBytes, st.HeadRecords, st.Streams, st.IdentityBytes, st.HeadAge)
			sh.reusable += st.ReusableBytes

			if segments, bytes, _, ok := eng.WALState(); ok {
				sh.walSegments += int64(segments)
				sh.walBytes += bytes
			}
		}
	}

	for sig, sh := range shapes {
		name := sig.String()
		s.obs.Head.Record(ctx, name, sh.bytes, sh.items, sh.series, sh.identity, sh.age)
		s.obs.Head.RecordReusable(ctx, name, sh.reusable)
		s.obs.WAL.Record(ctx, name, sh.walSegments, sh.walBytes)
	}
}

// recordSignals are the signals served by a record engine, in a form a loop can range over without
// allocating (unlike [Storage.recordEnginesBySignal], which builds a map).
var recordSignals = [...]signal.Signal{signal.Log, signal.Trace, signal.Profile, signal.Exemplar}

// recordEngineSnapshot snapshots the record engines this node holds for one signal; nil for a
// signal no record engine serves. It lets a caller that walks only some signals pay for only those
// snapshots.
func (s *Storage) recordEngineSnapshot(sig signal.Signal) map[signal.TenantID]*recordengine.Engine {
	switch sig {
	case signal.Log:
		return s.logEngineSnapshotByTenant()
	case signal.Trace:
		return s.traceEngineSnapshotByTenant()
	case signal.Profile:
		return s.profileEngineSnapshotByTenant()
	case signal.Exemplar:
		return s.exemplarEngineSnapshotByTenant()
	default:
		return nil
	}
}

// recordEnginesBySignal snapshots every record engine this node holds, keyed by signal.
func (s *Storage) recordEnginesBySignal() map[signal.Signal]map[signal.TenantID]*recordengine.Engine {
	out := make(map[signal.Signal]map[signal.TenantID]*recordengine.Engine, len(recordSignals))
	for _, sig := range recordSignals {
		out[sig] = s.recordEngineSnapshot(sig)
	}

	return out
}

// admitMerge reserves bytes from the process-wide merge budget. It is what makes each engine's
// per-merge share real: every engine in the process draws on one pool, so concurrent merges cannot
// collectively hold more than [Options.MergeMemoryBytes].
//
// Every caller waits except the maintenance cycle's own merges. [Storage.runMaintenance] cannot
// service a size-triggered flush until the whole cycle's fan-out returns, so a merge parking here
// would hold back every engine's memory relief for the rest of the cycle.
func (s *Storage) admitMerge(ctx context.Context, bytes int64, wait bool) (func(), bool, error) {
	var releaseMerge func()
	if !wait {
		var ok bool
		releaseMerge, ok = s.mergePool.TryAcquire(bytes)
		if !ok {
			s.obs.Merge.AdmissionRefused(ctx, "merge")
			return nil, false, nil
		}
	} else {
		var err error
		releaseMerge, err = s.mergePool.AcquireObserved(ctx, bytes, s.obs.Memory.Merge)
		if err != nil {
			return nil, false, err
		}
	}
	var releaseBuild func()
	if !wait {
		var ok bool
		releaseBuild, ok = s.buildPool.TryAcquire(bytes)
		if !ok {
			s.obs.Merge.AdmissionRefused(ctx, "build")
			releaseMerge()
			return nil, false, nil
		}
	} else {
		var err error
		releaseBuild, err = s.buildPool.AcquireObserved(ctx, bytes, s.obs.Memory.BuildMerge)
		if err != nil {
			releaseMerge()
			return nil, false, err
		}
	}
	return func() { releaseBuild(); releaseMerge() }, true, nil
}

// mergeConcurrency is the *ceiling* on how many merges may run at once — the maintenance fan-out,
// bounded by the number of engines there are to merge. The engines lower it further from their
// memory budget ([memlimit.MergeConcurrency]), so a small-memory node runs few merges with a usable
// allowance each rather than many that each hold too little to make progress. Every signal's
// engines count: they share one process and one disk, and the maintenance loop merges them through
// the same fan-out.
func (s *Storage) mergeConcurrency() int {
	s.tmu.Lock()
	n := len(s.tenants) + len(s.logTenants) + len(s.traceTenants) + len(s.profileTenants) + len(s.exemplarTenants)
	s.tmu.Unlock()

	return max(min(s.mergeFanoutLimit(), n), 1)
}

func (s *Storage) mergeFanoutLimit() int {
	limit := s.maintenanceConcurrency()
	if s.opts.MergeConcurrency > 0 {
		limit = min(limit, s.opts.MergeConcurrency)
	}
	return limit
}

// maintenanceConcurrency is the parallel flush/merge/fsync fan-out cap for the background loops,
// from [Options.MaintenanceConcurrency] or a CPU-derived default.

func (s *Storage) maintenanceConcurrency() int {
	if s.opts.MaintenanceConcurrency > 0 {
		return s.opts.MaintenanceConcurrency
	}

	return parallel.DefaultLimit()
}

// ownedTenants reconciles cluster compaction ownership for the given tenant ids and returns the
// set this node owns. It returns nil in single-node mode (every tenant is owned).
func (s *Storage) ownedTenants(ctx context.Context, tids map[signal.TenantID]struct{}) map[signal.TenantID]struct{} {
	if s.cluster == nil {
		return nil
	}

	shards := make([]string, 0, len(tids))
	for tid := range tids {
		shards = append(shards, string(s.normalizeTenant(tid)))
	}

	owned, err := s.cluster.ownership.Reconcile(ctx, s.cluster.membership.Ring(), shards)
	if err != nil {
		return map[signal.TenantID]struct{}{} // on error, own nothing this tick (retry next)
	}

	out := make(map[signal.TenantID]struct{}, len(owned))
	for _, shard := range owned {
		out[signal.TenantID(shard)] = struct{}{}
	}

	return out
}

// retainFrom converts a tenant's retention policy into an absolute cutoff timestamp (unix
// nanoseconds) for one signal; 0 means retain forever. sizeCutoff is that signal's size-budget cutoff
// (0 when no byte budget binds it, see [Storage.sizeCutoffFor]): whichever budget binds first — age
// or bytes — wins. The age window is per signal too, so exemplars can expire ahead of everything else
// ([tenant.Retention.PerSignal]).
func (s *Storage) retainFrom(tid signal.TenantID, sig signal.Signal, sizeCutoff int64) int64 {
	// tid may be a shard key ({tenant}/_s{idx}) when a signal is sharded; policy is per real tenant.
	ret := s.tenant.Resolve(s.normalizeTenant(tenantOfShard(tid))).Retention

	return max(retentionCutoff(ret, sig, time.Now().UnixNano()), sizeCutoff)
}

// metricMergeOptions resolves a metric tenant's policy into the absolute merge parameters —
// retention cutoff plus downsampling tiers — for one maintenance pass. Resolving against a single
// now keeps the whole merge deterministic (the engine reads no clock). Downsampling applies to
// metrics only (the record signals are append-only event data; rolling them up would destroy them).
// sizeCutoff is the tenant's size-budget cutoff, folded into RetainFrom the same way (see
// [Storage.retainFrom]).
func (s *Storage) metricMergeOptions(tid signal.TenantID, sizeCutoff int64) engine.MergeOptions {
	return s.metricMergeOptionsDecision(tid, retentionDecision{cutoff: sizeCutoff})
}

func (s *Storage) metricMergeOptionsDecision(tid signal.TenantID, size retentionDecision) engine.MergeOptions {
	now := s.now()
	// In cluster mode tid is a shard key ({tenant}/_s{idx}); policy is per real tenant.
	realTenant := s.normalizeTenant(tenantOfShard(tid))
	p := s.tenant.Resolve(realTenant)

	var recompress *engine.RecompressSpec

	if p.Recompress.After > 0 {
		level := compress.Level(tenant.DefaultRecompressLevel)
		if p.Recompress.Level > 0 {
			level = compress.Level(p.Recompress.Level)
		}

		recompress = &engine.RecompressSpec{
			Before:    now - p.Recompress.After.Nanoseconds(),
			Algorithm: compress.AlgorithmZSTD,
			Level:     level,
		}
	}

	var precision []engine.PrecisionTier

	for _, t := range p.Precision.Tiers {
		if t.Bits == 0 || t.Bits >= 64 {
			continue
		}

		precision = append(precision, engine.PrecisionTier{
			Before: now - t.After.Nanoseconds(),
			Bits:   t.Bits,
		})
	}

	decision := retentionDecisionFor(p.Retention, signal.Metric, now, size)
	return engine.MergeOptions{
		RetainFrom: decision.cutoff, RetentionBoundBy: decision.bound,
		Downsample: s.downsampleTiers(realTenant, p.Downsample, now),
		Recompress: recompress,
		Precision:  precision,
	}
}

// downsampleTiers resolves a tenant's downsampling policy against now, or nil when the policy fails
// [tenant.Downsample.Validate], warning once per tenant.
func (s *Storage) downsampleTiers(tid signal.TenantID, policy tenant.Downsample, now int64) []engine.DownsampleTier {
	if err := policy.Validate(); err != nil {
		if _, warned := s.downsampleRejected.LoadOrStore(tid, struct{}{}); !warned {
			s.obs.Log.Warn("downsample policy rejected; tenant is not downsampled",
				zap.String("tenant", string(tid)), zap.Error(err))
		}

		return nil
	}

	var tiers []engine.DownsampleTier

	for _, t := range policy.Tiers {
		if t.Interval <= 0 {
			continue
		}

		tiers = append(tiers, engine.DownsampleTier{
			Before:   downsampleCutoff(now, t),
			Interval: t.Interval.Nanoseconds(),
			Agg:      t.Agg,
		})
	}

	return tiers
}

// downsampleCutoff is now − After floored to whole rollup buckets of at least an hour, so the cutoff
// never splits a bucket and holds still for a quantum (see engine/ARCH.md).
func downsampleCutoff(now int64, t tenant.DownsampleTier) int64 {
	interval := t.Interval.Nanoseconds()
	quantum := interval * ((int64(time.Hour) + interval - 1) / interval)

	return timebucket.Of(now-t.After.Nanoseconds(), quantum)
}

// engineSnapshot returns the current tenant engines (a copy, so callers iterate without
// holding the lock).
func (s *Storage) engineSnapshot() []*engine.Engine {
	s.tmu.Lock()
	defer s.tmu.Unlock()

	out := make([]*engine.Engine, 0, len(s.tenants))
	for _, eng := range s.tenants {
		out = append(out, eng)
	}

	return out
}

// engineSnapshotByTenant is engineSnapshot keyed by tenant id (for policy lookup).
func (s *Storage) engineSnapshotByTenant() map[signal.TenantID]*engine.Engine {
	s.tmu.Lock()
	defer s.tmu.Unlock()

	out := make(map[signal.TenantID]*engine.Engine, len(s.tenants))
	maps.Copy(out, s.tenants)

	return out
}

// Accepted carries per-OTLP partial-success counts (DESIGN.md §5). It implements the
// OTLP partial-success semantics: accepted/rejected data points + a reason string.
type Accepted struct {
	// Accepted is the number of accepted data points (metric points, log records,
	// span, profile samples depending on signal).
	Accepted int64
	// Rejected is the number of rejected data points (e.g. over a tenant limit or
	// out of the OOO window). Rejections are reported back to the producer via OTLP
	// partial_success so it can retry.
	Rejected int64
	// RejectedReason is a machine-readable reason for rejections (empty if none).
	RejectedReason string
}

// The read path is the language-agnostic [Storage.Fetcher] seam, not a query-language method:
// this is a columnar storage library, and the embedder owns the query languages
// (PromQL/LogQL/TraceQL) — driving them over [fetch.Fetcher] (see the optional query/promql
// adapter). There is deliberately no Storage.Query / query-language type here.

// metricRun is what [Storage.WriteMetrics] resolves once per tenant-contiguous run of batches.
type metricRun struct {
	tenant   signal.TenantID
	eng      *engine.Engine
	admit    *tenantAdmission
	limits   tenant.Limits
	sampling int64
	floor    writeTimeFloor
}

func (s *Storage) metricRunFor(ctx context.Context, run metricRun, tid signal.TenantID) (metricRun, error) {
	if run.eng != nil && run.tenant == tid {
		return run, nil
	}

	eng, err := s.metricEngineFor(ctx, tid)
	if err != nil {
		return metricRun{}, err
	}

	pol := s.tenant.Resolve(s.normalizeTenant(tid))

	return metricRun{
		tenant:   tid,
		eng:      eng,
		admit:    s.admissionFor(tid),
		limits:   pol.Limits,
		sampling: pol.Sampling.MaxRowsPerSecond,
		floor:    s.writeTimeFloor(pol.Retention, signal.Metric),
	}, nil
}
