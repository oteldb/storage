package storage

import (
	"slices"
	"time"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/encoding"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/reliability"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/tenant"
)

// MetricCompactionDuplicatePolicy controls which raw duplicate may survive a background metric merge.
type MetricCompactionDuplicatePolicy string

const (
	// MetricCompactionDuplicateAny allows either value of a conflicting raw duplicate to survive.
	MetricCompactionDuplicateAny MetricCompactionDuplicatePolicy = "any"
	// MetricCompactionDuplicateLastWriteWins preserves the newest raw duplicate across merges.
	MetricCompactionDuplicateLastWriteWins MetricCompactionDuplicatePolicy = "last_write_wins"
)

// Options configures a [Storage]. Use [WithX] functional options to override
// defaults; [Open] applies them. The zero value is not valid — call [Open] (or
// [InMemory]) to construct a [Storage].
type Options struct {
	// RejectOutOfRetention rejects writes older than the tenant signal's configured retention age.
	// Disabled by default so historical backfill remains accepted.
	RejectOutOfRetention bool
	// Backend is the storage backend (memory/file/s3). If nil, [Open] defaults to
	// [backend.Memory] — the in-memory, ephemeral engine (DESIGN.md §5).
	Backend backend.Backend

	// Cluster is the cluster configuration. nil ⇒ single-node (the cluster layer
	// is absent, DESIGN.md §3, §11). Single-node users ignore L0 entirely.
	Cluster *cluster.Config

	// Tenant derives a record's tenant id from its Resource and Scope (so one OTLP
	// batch may fan out to many tenants). If nil, every record routes to "default".
	//
	// The id "wal", and any id whose first "/"-separated segment is "wal" in any letter case, is
	// reserved: it would key its data under the directory a WAL kept at <backend root>/wal occupies.
	// So is any id containing a backslash, a path separator on Windows. Records routed to one are
	// rejected with reason "reserved_tenant"; one already persisted is skipped at [Open] and never
	// served (see storage.tenant.reserved_skipped).
	Tenant func(signal.Resource, signal.Scope) signal.TenantID

	// Tenancy resolves a tenant id to limits, retention, downsampling, and routing.
	// If nil, a permissive default resolver is used.
	Tenancy tenant.Resolver

	// Encoding is the default codec-chain profile per column kind (DESIGN.md §6).
	// If nil, a sensible default is used.
	Encoding encoding.Profile

	// Durability is the WAL + flush policy. [DurabilityEphemeral] disables both —
	// the in-memory engine: the head answers all queries and "flushed" parts are
	// kept in RAM and dropped on [Storage.Close] (DESIGN.md §5).
	Durability Durability

	// ReadOnly opens a store that never mutates its backend, for the whole life of the handle:
	// a backup, a verifier, an offline inspector. It is not merely a policy — it is what the
	// default open cannot give, because recovery sweeps orphan objects (part objects the bucket
	// index no longer names) before any caller-settable state exists, so a read-only consumer
	// deleted from the directory it was only pointed at.
	//
	// It selects the sweep-nothing load: parts are reconstructed from the bucket index, an object
	// the index names but the backend lacks becomes a pending want that reads disclaim rather than
	// a repair commit, and nothing is deleted or written. On top of that the handle refuses every
	// write for its lifetime — [Storage.WriteMetrics]/[Storage.WriteLogs]/[Storage.WriteTraces]/
	// [Storage.WriteProfiles], [Storage.Reset], and every mutating [Admin] call return an error
	// wrapping [ErrReadOnly] — no background maintenance loop runs (so no flush, merge, retention,
	// or recompression), no WAL is opened or replayed, and [Storage.Close] drains nothing.
	// Queries are unaffected.
	//
	// [Open] refuses combinations that cannot honor that guarantee: a [Cluster] (a member writes
	// parts, replicates, and rebalances by definition), a [WALDir] (replay checkpoints and the
	// recovered head could never be flushed), and an ephemeral backend (nothing is ever recovered
	// from it, so the store would be permanently and silently empty).
	ReadOnly bool

	// WALDir is the WAL directory for the file backend with durability enabled.
	// Ignored when [Durability] is [DurabilityEphemeral]; required in cluster mode
	// ([Cluster]) on a durable backend, where a node that cannot restore its unflushed
	// head on restart would serve reads as a ring owner with that head missing.
	//
	// It must not overlap a local backend's directory ([backend.LocalDir], e.g. the file
	// backend's root): [Open] refuses a WALDir equal to, inside, or containing it, since the
	// backend lists, deletes and prunes directories anywhere under its root. Keep the two
	// side by side instead (e.g. /data/parts and /data/wal).
	WALDir string

	// WALSync selects the WAL policy (default [WALSyncNone]). [WALNone] disables the WAL.
	WALSync WALSyncMode

	// WALSyncInterval is the background fsync period when [WALSync] is [WALSyncInterval]. Zero ⇒
	// default. (Resolved into a duration internally.)
	WALSyncInterval int64 // nanoseconds

	// FlushThresholdBytes is the per-engine head size (buffered record/sample bytes) at which a
	// flush to an immutable part is triggered ahead of [FlushInterval], so an ingest burst is
	// bounded by bytes and not only by the flush cadence. The write path pokes the maintenance
	// loop when a write leaves a head at or above it; the loop stays the only flusher.
	// Zero ⇒ [defaultFlushThresholdBytes]; negative ⇒ no size trigger (interval only). It is not
	// a reject limit — see [tenant.Limits.MaxInFlightBytes] for that.
	FlushThresholdBytes int64

	// ReadCacheBytes enables an in-memory cache over backend read objects (immutable part
	// columns/manifests/marks/index), sized to this many bytes. It targets the cold tier
	// (file/S3), where a part is otherwise re-read on every query; recommended for those
	// deployments. Zero disables it, and it is always skipped for an ephemeral (in-memory)
	// backend, which is already RAM. See [backend.Cached].
	ReadCacheBytes int64

	// PostingCacheBytes reserves bytes from ReadCacheBytes for broad exact posting bitmaps.
	// Zero leaves bitmap caching disabled.
	PostingCacheBytes int64

	// DecodeCacheBytes enables a per-tenant LRU cache of *decoded* part columns, sized to this many
	// bytes. It eliminates the column re-decode that the read cache cannot — a hit returns the
	// already-decoded arrays — so it helps every backend (a decode is CPU even when the read is
	// RAM-fast). With it, a fetch also prefetches its parts' decodes concurrently. Zero disables it.
	DecodeCacheBytes int64

	// RecordDecodeCacheBytes bounds the shared cache of parsed column directories and decompressed
	// frames for record queries. Zero disables it. The budget is capped just below 4 GiB.
	RecordDecodeCacheBytes int64

	// ProfileSymbolCacheBytes bounds the cache of decoded profile symbol tables that
	// [Storage.ProfileResolver] reads, keyed by part: a part's tables decode once, not on every
	// flamegraph query. Zero ⇒ [defaultProfileSymbolCacheBytes]; negative disables it. Budgets of
	// 4 GiB or more are capped just below 4 GiB, and a part decoding larger than the budget is served
	// uncached.
	ProfileSymbolCacheBytes int64

	// DecodeMemoryBytes caps the total in-flight decoded column bytes across concurrent queries,
	// process-wide (one budget shared by every tenant engine): a query reserves its estimated
	// decode footprint before reading any part, blocking while the budget is exhausted, so query
	// concurrency cannot drive the resident heap past the cap — N heavy queries serialize through
	// it instead of each materializing whole columns at once. It trades tail latency under
	// saturation for a memory ceiling; size it to the process memory budget minus the caches and
	// baseline. Zero disables it (no admission control). A query whose own footprint exceeds the
	// whole budget is admitted alone (it cannot be bounded below its own footprint).
	DecodeMemoryBytes int64

	// MaxQueryBytes caps what one query may hold before it is refused with an error wrapping
	// [readbudget.ErrExceeded]. It bounds a *single* query against the process, which is the gap
	// DecodeMemoryBytes leaves: that budget queues concurrent queries behind a shared ceiling but
	// admits an over-budget query alone rather than refusing it, and it covers only the metric engine
	// — the record engines (logs, traces, profiles) had no admission control at all. So an unselective
	// read — every span in a wide window to answer one tag lookup — had nothing between it and the
	// process memory.
	//
	// Record fetches reserve selected-column decode scratch one part at a time and projected
	// result buffers as matching in-window rows accumulate. Scratch is returned between parts;
	// result reservations remain until the iterator closes. Unsized legacy columns use a
	// conservative whole-part bound. Narrow windows still pay for whole timestamp arrays.
	//
	// In cluster mode the aggregator sends its remaining allowance with the request; a receiver may
	// only use it to tighten its own limit, never to raise it.
	//
	// It covers record *fetches*. The enumeration reads — [Storage.ColumnValues], the per-signal
	// Series and Keys lookups — are not admitted: they build a distinct set whose size is not
	// predictable from part metadata, so they need incremental accounting rather than an up-front
	// estimate. A high-cardinality enumeration is still unbounded.
	//
	// Zero ⇒ a share of the detected process budget (GOMEMLIMIT, else the cgroup limit, else host
	// memory); negative ⇒ unbounded, for an embedder that bounds reads itself.
	MaxQueryBytes int64
	// MaxRecordReadBytes bounds read reservations across all record engines opened by this Storage.
	// Zero uses half the detected memory limit (512 MiB without one) when MaxQueryBytes enables
	// read budgeting. Negative disables the shared cap.
	MaxRecordReadBytes int64

	// MergeMemoryBytes budgets maintenance workspace independently of stored part size. Merges
	// use at most three quarters of this admission pool; flushes can use the remaining reservation.
	// Metrics flushes reserve incremental encoding workspace; their frozen samples remain in
	// HeadBytes and tenant in-flight admission. Record flush reservations also include frozen input.
	// Both reserve estimated working sets from the shared pool. An oversized indivisible
	// operation runs alone, so this is an admission estimate rather than a hard RSS ceiling.
	// Zero derives one eighth of the process limit; negative disables budgeting and build overlap.
	// Memory and the merge concurrency limit jointly bound merge fan-out. Background merges defer when
	// their allowance is unavailable; the independent pressure worker still services flush wakes.
	MergeMemoryBytes int64

	// BuildMemoryBytes overrides shared flush/merge admission capacity without changing their
	// workspace targets. Zero retains the allowance derived from MergeMemoryBytes.
	BuildMemoryBytes int64

	// MetricFlushMemoryBytes overrides the metric flush job workspace target. Zero retains one
	// quarter of the allowance derived from MergeMemoryBytes, independently of BuildMemoryBytes.
	MetricFlushMemoryBytes int64

	// MinFreeBytes is the headroom each engine leaves unused on a backend that reports free space.
	// Once the medium holds less than a pending flush plus this, the engine refuses to flush and
	// starts rejecting writes with an error wrapping [backend.ErrNoSpace] rather than accepting data
	// it cannot store — reads keep answering from what is on disk, and the state clears on its own
	// when a later flush finds room. The headroom is what leaves compaction a way out: a merge must
	// write its output before it can retire the inputs that would free the space. Zero ⇒
	// a small default; negative ⇒ the byte axis is not checked.
	MinFreeBytes int64

	// MinFreeInodes is the same headroom on the object-count axis, for a backend that reports free
	// inodes (a unix filesystem with a fixed inode table). It is a separate axis because a part is
	// many small objects: a volume with terabytes free can still fail every create. Zero ⇒ a small
	// default; negative ⇒ the inode axis is not checked.
	MinFreeInodes int64

	// OrphanGrace is how long after it was written a part that no bucket index names stays exempt
	// from the orphan sweep an engine runs when it loads its parts (at [Open], and on a cluster
	// owner's backfill reload). A flush or merge writes a part's objects before it commits the index
	// that names them, so over a store several nodes write — S3, or any backend every node sees — an
	// unnamed part may be another node's work still in flight, and deleting it would lose the rows
	// that node then commits. The age is read from the part's id, which carries the writer's clock.
	//
	// It must exceed the longest flush or merge plus the clock skew between nodes. A merge is the
	// long one: at the default 16 GiB merge ceiling it reads and writes up to 32 GiB, which one hour
	// covers above ~10 MiB/s sustained. Raise it with the merge ceiling
	// ([tenant.Limits.MaxMergePartSize]) or over a slower store. The cost of a larger value is that
	// a failed flush's leftovers wait that long, and then until the next load, before they are
	// reclaimed; the storage.parts.orphans_deferred counter shows them. Zero ⇒ one hour.
	OrphanGrace time.Duration

	// AggregateStats writes a per-series aggregate sidecar (count/sum/min/max) alongside each metric
	// part, so [Storage.AggregateMetrics] answers a range-covering aggregate without decoding the
	// value column — returning one number per series instead of every sample. It costs a little
	// storage per series; off by default. AggregateMetrics works without it (by decoding).
	AggregateStats bool
	// MetricFloatGroups enables experimental per-series value compression for new metric parts.
	// Deploy compatible readers on every replica before enabling it.
	MetricFloatGroups bool
	// MetricSeriesChunks writes bounded numeric chunks and packs adjacent one-point series at flush.
	MetricSeriesChunks bool
	// MetricCompactionDuplicatePolicy defaults to any for ordinary background compaction of
	// known-raw metrics on standalone file stores. Use last_write_wins for stable corrections.
	MetricCompactionDuplicatePolicy MetricCompactionDuplicatePolicy
	// MetricAsyncPressureFlush pipelines eligible disk heads within the resident target.
	MetricAsyncPressureFlush bool
	// MetricPressureGenerations permits two frozen generations; zero and one retain the default.
	MetricPressureGenerations int
	metricIngestionDefaults   bool
	// MetricPackedWAL packs singleton references to confirmed descriptors in the local WAL.
	// Requires a standalone separate-series engine with fixed pressure rotation and a WAL.
	MetricPackedWAL bool
	// MetricSeriesReferences enables compact metric indexes on separate-series catalogs.
	MetricSeriesReferences bool
	// MetricResidentHeadBytes overrides the disk-index resident head target per engine.
	// Zero uses a share of the node budget in a cluster and 128 MiB otherwise.
	// One atomic append may exceed the target; pressure flushes happen before subsequent writes.
	MetricResidentHeadBytes int64
	// MetricHeadRotationBytes sets a separate active head target for two frozen generations.
	// Zero keeps the target at half the resident limit.
	MetricHeadRotationBytes int64
	// MetricRetainedHeadIdentityBytes limits retained registry memory across standalone sample rotations.
	// With fixed two-generation rotation, assigned IDs reserve two rotation targets and use the
	// remaining resident head allowance by default. Canonical IDs use zero to disable retention.
	MetricRetainedHeadIdentityBytes int64
	// MetricSeriesCacheBytes bounds the historical ID/watermark cache per metric engine.
	// Separate metadata mode shares this budget with retained sorted identity IDs.
	// Standalone assigned IDs use a separate binding cache limited to twice this budget,
	// 1 GiB and one eighth of the process memory limit.
	// Zero uses 512 MiB, allocated on demand; negative disables both caches.
	MetricSeriesCacheBytes int64

	// FlushInterval is the periodic cadence for flushing heads and running compaction and
	// retention. A durable store defaults to one minute when this is zero. Size-triggered
	// flushes can happen earlier. A periodic tick defers a metric head younger than half the
	// interval to avoid draining a nearly empty head just after a size-triggered flush.
	// A negative value leaves maintenance to [Admin].
	// Ephemeral in-memory stores have no default flush interval.
	FlushInterval int64 // nanoseconds

	// OOOWindow is the out-of-order ingestion window in nanoseconds: a per-series (per-stream, on
	// the record path) lateness bound. A sample or record older than OOOWindow behind its *own*
	// series' newest admitted timestamp is rejected (and counted), so a lagging series is never shed
	// because a faster one ran ahead, and a series' first data point is never out of order.
	// Zero ⇒ default.
	OOOWindow int64 // nanoseconds

	// MaintenanceConcurrency caps how many engines the background maintenance loop flushes/merges
	// (and fsyncs) concurrently. Engines are independent per-tenant/per-signal shards, so this
	// bounds the parallel compaction fan-out against the backend. Zero ⇒ a CPU-derived default.
	// Between ticks, one catch-up batch takes at most this many single-group merges.
	MaintenanceConcurrency int

	// MergeConcurrency caps background compaction without reducing flush or WAL sync fan-out.
	// Zero uses MaintenanceConcurrency or its CPU-derived default.
	MergeConcurrency int
	// LogMerge optionally tunes horizontal log compaction by input size.
	LogMerge recordengine.LogMergeConfig
	// LogMergeTenant scopes the layout to one tenant. Empty applies it to all tenants.
	LogMergeTenant signal.TenantID

	// RecordVerticalMergeSignals selects workspace-based compaction for eligible log,
	// trace, and exemplar parts. Nil enables traces and honors the legacy log switch.
	// An explicit empty slice disables it for all signals.
	RecordVerticalMergeSignals []signal.Signal
	// RecordVerticalMerge is the legacy log switch when RecordVerticalMergeSignals is nil.
	RecordVerticalMerge bool

	// QuerySplitInterval, when > 0, makes [Storage.Fetcher] split a query's time window
	// into aligned sub-windows of this width (nanoseconds), fetched concurrently and merged
	// (the query-frontend "split by interval" technique). Zero ⇒ no splitting.
	QuerySplitInterval int64 // nanoseconds

	// QueryCacheEntries, when > 0, gives [Storage.Fetcher] a shared bounded-LRU results
	// cache of this many entries. Only fully-pushable (serializable-equality) requests over
	// an explicit tenant set are cached. Zero ⇒ no cache.
	QueryCacheEntries int

	// QueryCacheFreshness is the recent-window guard for the results cache, in nanoseconds: a
	// query whose window ends within this of now is not cached (new samples may still land in
	// it), so only settled/historical windows are memoized. 0 ⇒ no guard (cache every eligible
	// request). Ignored when QueryCacheEntries is 0.
	QueryCacheFreshness int64 // nanoseconds

	// Observability is injected, never owned (DESIGN.md §16): the library logs, traces, and meters
	// through the embedder's handles and is a zero-overhead no-op when they are unset. The library
	// imports only the OTel API; the embedder owns the SDK, sampling, and exporters.
	//
	// Logger is the zap logger (nil ⇒ a no-op logger). TracerProvider supplies OTel spans (nil ⇒
	// the OTel noop tracer). MeterProvider supplies OTel metrics, including the mandatory admission
	// meta-metrics (nil ⇒ the OTel noop meter).
	Logger         *zap.Logger
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider

	// Retry tunes how the library survives unreliable transports: per-attempt timeouts, bounded
	// retries, and hedged (opportunistic concurrent) reads across cluster replicas. The zero value
	// selects [reliability.Default] (a mild, LAN-safe profile); set [reliability.LossyEnvironment]
	// (or a custom config) for networks that drop/stall/30s-timeout requests. It governs the cluster
	// RPCs; the S3 backend is configured independently where it is constructed.
	Retry reliability.RetryConfig
}

// retryConfig returns the configured retry profile, defaulting to [reliability.Default] when unset.
func (o *Options) retryConfig() reliability.RetryConfig {
	if !o.Retry.Enabled() {
		return reliability.Default()
	}

	return o.Retry
}

// Durability is the WAL + flush policy (DESIGN.md §5, §8).
type Durability uint8

const (
	// DurabilityDefault is the default durability for a durable backend (WAL on,
	// flush to backend). For the in-memory engine use [DurabilityEphemeral].
	DurabilityDefault Durability = iota
	// DurabilityEphemeral disables the WAL and durable flush: the head answers all
	// queries and "flushed" parts live in RAM, dropped on [Storage.Close]. This is
	// the in-memory engine and the default in tests (DESIGN.md §5).
	DurabilityEphemeral
)

// WALSyncMode controls the WAL on a durable backend.
type WALSyncMode uint8

const (
	// WALSyncNone (default) lets WAL writes settle in the OS page cache: they survive a process
	// crash (recovery replays them) but not necessarily a power loss.
	WALSyncNone WALSyncMode = iota
	// WALSyncAlways fsyncs after every WAL record — power-loss durable, slowest.
	WALSyncAlways
	// WALSyncInterval fsyncs every engine's WAL in the background every [Options.WALSyncInterval]:
	// a bounded power-loss window at a fraction of the cost of WALSyncAlways.
	WALSyncInterval
	// WALNone disables the WAL. A crash loses accepted writes that have not been flushed.
	WALNone
)

// Option is a functional option applied to [Options] by [Open]/[InMemory].
type Option func(*Options)

// WithBackend sets the storage backend.
func WithBackend(b backend.Backend) Option { return func(o *Options) { o.Backend = b } }

// WithCluster sets the cluster configuration. nil ⇒ single-node.
func WithCluster(c *cluster.Config) Option { return func(o *Options) { o.Cluster = c } }

// WithTenancy sets the tenant policy resolver.
func WithTenancy(r tenant.Resolver) Option { return func(o *Options) { o.Tenancy = r } }

// WithTenant sets the record→tenant routing callback (resource/scope → tenant id).
func WithTenant(fn func(signal.Resource, signal.Scope) signal.TenantID) Option {
	return func(o *Options) { o.Tenant = fn }
}

// WithEncoding sets the default encoding profile.
func WithEncoding(p encoding.Profile) Option { return func(o *Options) { o.Encoding = p } }

// WithDurability sets the WAL + flush policy.
func WithDurability(d Durability) Option { return func(o *Options) { o.Durability = d } }

// WithReadOnly opens a store that never mutates its backend and refuses every write for the life
// of the handle. See [Options.ReadOnly] for what it suppresses and which option combinations
// [Open] refuses with it.
func WithReadOnly() Option { return func(o *Options) { o.ReadOnly = true } }

// WithWALDir sets the WAL directory (file backend + durability).
func WithWALDir(dir string) Option { return func(o *Options) { o.WALDir = dir } }

// WithWALSync sets the WAL policy. [WALNone] disables logging and replay.
func WithWALSync(m WALSyncMode) Option { return func(o *Options) { o.WALSync = m } }

// WithWALSyncInterval selects background fsync ([WALSyncInterval]) every d.
func WithWALSyncInterval(d time.Duration) Option {
	return func(o *Options) { o.WALSync = WALSyncInterval; o.WALSyncInterval = int64(d) }
}

// defaultWALSyncInterval is the background fsync period when [WALSyncInterval] is selected without an
// explicit interval.
const defaultWALSyncInterval = 200 * time.Millisecond

// defaultFlushInterval gives low-rate heads time to accumulate larger parts before compaction.
const defaultFlushInterval = time.Minute

// walSyncInterval returns the background WAL fsync period, or 0 when background syncing is off (no
// WAL, or a non-interval sync mode).
func (o *Options) walSyncInterval() time.Duration {
	if o.WALSync != WALSyncInterval || o.WALDir == "" {
		return 0
	}

	if o.WALSyncInterval > 0 {
		return time.Duration(o.WALSyncInterval)
	}

	return defaultWALSyncInterval
}

// defaultFlushThresholdBytes is the per-engine head size that triggers a flush ahead of the
// interval when [Options.FlushThresholdBytes] is left at zero. It matches [defaultMaxPartBytes], so
// the size trigger fires just as the head has grown into a full part: an ingest burst is bounded by
// bytes rather than by the flush cadence alone.
const defaultFlushThresholdBytes = 64 << 20 // 64 MiB

// flushThresholdBytes returns the head size that triggers an early flush, or 0 when the size
// trigger is disabled (a negative [Options.FlushThresholdBytes]).
func (o *Options) flushThresholdBytes() int64 {
	switch {
	case o.FlushThresholdBytes > 0:
		return o.FlushThresholdBytes
	case o.FlushThresholdBytes < 0:
		return 0
	default:
		return defaultFlushThresholdBytes
	}
}

// WithFlushThresholdBytes sets the head flush size threshold. Zero keeps
// [defaultFlushThresholdBytes]; a negative value disables the size trigger, leaving
// [Options.FlushInterval] as the only one. See [Options.FlushThresholdBytes].
func WithFlushThresholdBytes(n int64) Option { return func(o *Options) { o.FlushThresholdBytes = n } }

// defaultProfileSymbolCacheBytes is the profile symbol cache budget when
// [Options.ProfileSymbolCacheBytes] is left at zero.
const defaultProfileSymbolCacheBytes = 128 << 20 // 128 MiB

func (o *Options) profileSymbolCacheBytes() int64 {
	if o.ProfileSymbolCacheBytes == 0 {
		return defaultProfileSymbolCacheBytes
	}

	return o.ProfileSymbolCacheBytes
}

// WithProfileSymbolCache sizes the decoded profile symbol cache. Zero keeps
// [defaultProfileSymbolCacheBytes]; a negative value disables it. See
// [Options.ProfileSymbolCacheBytes].
func WithProfileSymbolCache(maxBytes int64) Option {
	return func(o *Options) { o.ProfileSymbolCacheBytes = maxBytes }
}

// WithReadCache enables an in-memory object cache over the backend, sized to maxBytes (the
// object-store read cache for the cold tier). Skipped for an ephemeral backend. See [Options.ReadCacheBytes].
func WithReadCache(maxBytes int64) Option { return func(o *Options) { o.ReadCacheBytes = maxBytes } }

// WithPostingCache reserves part of the backend read budget for exact posting bitmaps.
func WithPostingCache(maxBytes int64) Option {
	return func(o *Options) { o.PostingCacheBytes = maxBytes }
}

// WithDecodeCache enables a per-tenant LRU cache of decoded part columns, sized to maxBytes, plus
// concurrent prefetch of a fetch's parts. See [Options.DecodeCacheBytes].
func WithDecodeCache(maxBytes int64) Option {
	return func(o *Options) { o.DecodeCacheBytes = maxBytes }
}

// WithRecordDecodeCache shares one cache budget across all record engines in a store.
func WithRecordDecodeCache(maxBytes int64) Option {
	return func(o *Options) { o.RecordDecodeCacheBytes = maxBytes }
}

// WithDecodeMemory caps the process-wide in-flight decoded column bytes across concurrent queries
// (decode admission control), shared by every tenant engine. Zero disables it. See
// [Options.DecodeMemoryBytes].
func WithDecodeMemory(maxBytes int64) Option {
	return func(o *Options) { o.DecodeMemoryBytes = maxBytes }
}

// WithMergeMemory caps the memory concurrent merges may hold as output buffers, and through that
// the size a merged part grows to before it is sealed. Zero derives it from GOMEMLIMIT. See
// [Options.MergeMemoryBytes].
func WithMergeMemory(maxBytes int64) Option {
	return func(o *Options) { o.MergeMemoryBytes = maxBytes }
}

// WithBuildMemory sets shared admission capacity independently of the workspace targets.
func WithBuildMemory(maxBytes int64) Option {
	return func(o *Options) { o.BuildMemoryBytes = maxBytes }
}

// WithMetricFlushMemory sets the metric flush job workspace target.
func WithMetricFlushMemory(maxBytes int64) Option {
	return func(o *Options) { o.MetricFlushMemoryBytes = maxBytes }
}

// WithDiskReserve sets the free bytes and free inodes each engine keeps in hand before it refuses
// to flush and starts rejecting writes. Zero takes the defaults, negative disables that axis. See
// [Options.MinFreeBytes] and [Options.MinFreeInodes].
func WithDiskReserve(minFreeBytes, minFreeInodes int64) Option {
	return func(o *Options) {
		o.MinFreeBytes, o.MinFreeInodes = minFreeBytes, minFreeInodes
	}
}

// WithOrphanGrace sets how old an unnamed part must be before a load's orphan sweep deletes it. See
// [Options.OrphanGrace].
func WithOrphanGrace(d time.Duration) Option { return func(o *Options) { o.OrphanGrace = d } }

// WithAggregateStats writes the per-series aggregate sidecar that lets [Storage.AggregateMetrics]
// answer range-covering aggregates without decoding. See [Options.AggregateStats].
func WithAggregateStats() Option { return func(o *Options) { o.AggregateStats = true } }

// WithFlushInterval sets the head flush time interval in nanoseconds. Zero keeps the durable-store
// default ([defaultFlushInterval]); a negative value disables the background flush/compaction loop
// entirely (manual/[Admin]-driven maintenance only). See [Options.FlushInterval].
func WithFlushInterval(ns int64) Option { return func(o *Options) { o.FlushInterval = ns } }

// WithOOOWindow sets the out-of-order ingestion window in nanoseconds.
func WithOOOWindow(ns int64) Option { return func(o *Options) { o.OOOWindow = ns } }

// WithMaintenanceConcurrency caps the background maintenance loop's parallel flush/merge fan-out
// across engines. Zero ⇒ a CPU-derived default.
func WithMaintenanceConcurrency(n int) Option {
	return func(o *Options) { o.MaintenanceConcurrency = n }
}

// WithMergeConcurrency caps background compaction. See [Options.MergeConcurrency].
func WithMergeConcurrency(n int) Option {
	return func(o *Options) { o.MergeConcurrency = n }
}

// WithLogger sets the zap logger the library logs through (DESIGN.md §16). nil ⇒ a no-op logger.
func WithLogger(l *zap.Logger) Option { return func(o *Options) { o.Logger = l } }

// WithTracerProvider sets the OTel tracer provider for the library's spans. nil ⇒ the noop tracer.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *Options) { o.TracerProvider = tp }
}

// WithMeterProvider sets the OTel meter provider for the library's metrics (including the admission
// meta-metrics). nil ⇒ the noop meter.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *Options) { o.MeterProvider = mp }
}

// WithRetry sets the transport reliability profile (per-attempt timeouts, bounded retries, hedged
// reads). Use [reliability.LossyEnvironment] in noisy networks; the zero config keeps the mild
// [reliability.Default].
func WithRetry(c reliability.RetryConfig) Option { return func(o *Options) { o.Retry = c } }

// WithQuerySplitInterval enables split-by-interval on [Storage.Fetcher]: a query window is
// divided into aligned sub-windows of ns nanoseconds, fetched concurrently and merged. ns ≤ 0
// disables splitting.
func WithQuerySplitInterval(ns int64) Option {
	return func(o *Options) { o.QuerySplitInterval = ns }
}

// WithQueryCache enables a shared bounded-LRU results cache on [Storage.Fetcher] holding at most
// maxEntries results. maxEntries ≤ 0 disables the cache. Only fully-pushable equality requests
// over an explicit tenant set are cached, and entries do not auto-invalidate.
func WithQueryCache(maxEntries int) Option {
	return func(o *Options) { o.QueryCacheEntries = maxEntries }
}

// WithQueryCacheFreshness sets the results-cache recent-window guard in nanoseconds: a query whose
// window ends within ns of now is not cached, so only settled windows are memoized. ns ≤ 0
// disables the guard. Has effect only with the cache enabled (see [WithQueryCache]).
func WithQueryCacheFreshness(ns int64) Option {
	return func(o *Options) { o.QueryCacheFreshness = ns }
}

// ErrClosed is returned by [Storage] methods after [Storage.Close].
var ErrClosed = errors.New("storage: closed")

// ErrNotEphemeral is returned by [Storage.Reset] when the backend is durable: Reset wipes
// all ingested data and is only permitted on an ephemeral (in-memory) store.
var ErrNotEphemeral = errors.New("storage: reset requires an ephemeral backend")

// ErrReadOnly is returned (wrapped) by every mutating [Storage] and [Admin] method when the store
// was opened with [WithReadOnly].
var ErrReadOnly = errors.New("storage: read-only")

// errOptionInvalid is returned by [Open] for an invalid option combination.
func errOptionInvalid(reason string) error {
	return errors.Errorf("storage: invalid options: %s", reason)
}

func (o *Options) walEnabled() bool {
	return o.WALSync != WALNone && o.WALDir != ""
}

// validate checks the option combination before construction.
func (o *Options) validate() error {
	if o.MergeConcurrency < 0 {
		return errOptionInvalid("MergeConcurrency must not be negative")
	}
	for _, sig := range o.RecordVerticalMergeSignals {
		switch sig {
		case signal.Log, signal.Trace, signal.Exemplar:
		default:
			return errOptionInvalid("RecordVerticalMergeSignals supports log, trace, or exemplar, got " + sig.String())
		}
	}
	if o.BuildMemoryBytes < 0 || o.MetricFlushMemoryBytes < 0 {
		return errOptionInvalid("BuildMemoryBytes and MetricFlushMemoryBytes must not be negative")
	}
	if err := o.validateMetricLayout(); err != nil {
		return err
	}

	if o.Durability == DurabilityEphemeral && o.WALDir != "" {
		return errOptionInvalid("WALDir must be empty when Durability is Ephemeral")
	}

	if err := o.validateReadOnly(); err != nil {
		return err
	}

	if err := o.validateWALPlacement(); err != nil {
		return err
	}

	// A clustered node answers reads as a ring owner as soon as [Open] returns, and the read path
	// treats one owner's answer as complete. On a durable backend without a WAL, recovery restores
	// only the flushed parts: the node would serve everything written since its last flush as
	// missing, indistinguishable from real absence to the caller. Requiring the WAL keeps the head
	// recoverable, so the node is complete before it serves.
	if o.Cluster != nil && o.Backend != nil && !o.Backend.IsEphemeral() && !o.walEnabled() {
		return errOptionInvalid("an enabled WALDir is required in cluster mode on a durable backend: " +
			"without it a restarted node serves reads with its unflushed head missing")
	}

	return nil
}

func (o *Options) validateMetricLayout() error {
	switch o.MetricCompactionDuplicatePolicy {
	case "", MetricCompactionDuplicateAny, MetricCompactionDuplicateLastWriteWins:
	default:
		return errOptionInvalid("MetricCompactionDuplicatePolicy must be any or last_write_wins")
	}
	if o.MetricPressureGenerations < 0 || o.MetricPressureGenerations > 2 {
		return errOptionInvalid("MetricPressureGenerations must be zero, one or two")
	}
	if o.MetricPressureGenerations == 2 && !o.MetricAsyncPressureFlush && !o.metricIngestionDefaults {
		return errOptionInvalid("MetricPressureGenerations=2 requires MetricAsyncPressureFlush")
	}
	if o.MetricPackedWAL && (o.Cluster != nil || o.MetricHeadRotationBytes <= 0 ||
		!o.MetricAsyncPressureFlush || !o.walEnabled()) {
		return errOptionInvalid("MetricPackedWAL requires standalone separate series, fixed pressure rotation and an enabled WAL")
	}
	if o.uses64BitMetricIDs() && (o.MetricPackedWAL || o.MetricSeriesReferences) {
		return errOptionInvalid("the 64-bit metric ID build excludes MetricPackedWAL and MetricSeriesReferences")
	}
	if o.MetricAsyncPressureFlush && !o.canOverlapMetricFlush() {
		return errOptionInvalid("MetricAsyncPressureFlush requires writable disk series with a WALDir, or standalone WALNone")
	}
	if o.MetricResidentHeadBytes < 0 {
		return errOptionInvalid("MetricResidentHeadBytes must not be negative")
	}
	if o.MetricRetainedHeadIdentityBytes < 0 {
		return errOptionInvalid("MetricRetainedHeadIdentityBytes must not be negative")
	}

	if o.MetricHeadRotationBytes < 0 {
		return errOptionInvalid("MetricHeadRotationBytes must not be negative")
	}
	if o.MetricHeadRotationBytes > 0 {
		if o.metricPressureGenerations() != 2 || !o.automaticMetricHead() && o.MetricHeadRotationBytes > o.metricResidentHeadBytes()/2 {
			return errOptionInvalid("MetricHeadRotationBytes requires two generations and at most half the resident limit")
		}
	}
	return nil
}

// validateReadOnly refuses the [Options.ReadOnly] combinations that cannot keep the never-mutate
// guarantee, rather than half-supporting them. It runs before [Options.applyDefaults], so a nil
// backend still stands for the ephemeral default.
func (o *Options) validateReadOnly() error {
	if !o.ReadOnly {
		return nil
	}

	if o.Cluster != nil {
		return errOptionInvalid("ReadOnly and Cluster are mutually exclusive: a cluster member " +
			"writes parts, replicates, and rebalances, so it cannot promise not to mutate the backend")
	}

	if o.WALDir != "" {
		return errOptionInvalid("WALDir must be empty when ReadOnly: replay writes checkpoints, and " +
			"a recovered head could never be flushed")
	}

	if o.Backend == nil || o.Backend.IsEphemeral() {
		return errOptionInvalid("ReadOnly requires a durable backend: an ephemeral one recovers " +
			"nothing, so a read-only store over it is permanently empty")
	}

	return nil
}

// nodeLocalBackendUnshared reports the misconfiguration [Open] refuses: a clustered node whose
// backend looks node-private (see [backend.NodeLocal]) while [cluster.Config.PrivateBackend] is
// false. Peers then cannot read this node's flushed parts and nothing replicates them, so a
// rebalance handoff or a replica restart answers from parts that only another node holds — a hole
// the read path cannot tell apart from real absence.
//
// It refuses rather than warns because the configuration has no valid reading. The one that used
// to be claimed for it — a `file` root on a shared network mount, serving as the shared store —
// is not supported: the conditional write every index commit depends on is process-local on that
// backend (see backend/file), so two nodes over one mount both win the same swap and one commit is
// lost with nothing reporting it. A shared store means an object store.
func (o *Options) nodeLocalBackendUnshared() bool {
	return o.Cluster != nil && !o.Cluster.PrivateBackend && backend.IsNodeLocal(o.Backend)
}

// applyDefaults fills nil/zero fields with the documented defaults.
func (o *Options) applyDefaults() {
	if o.RecordVerticalMergeSignals == nil {
		if o.RecordVerticalMerge {
			o.RecordVerticalMergeSignals = append(o.RecordVerticalMergeSignals, signal.Log)
		}
		o.RecordVerticalMergeSignals = append(o.RecordVerticalMergeSignals, signal.Trace)
	} else {
		o.RecordVerticalMergeSignals = slices.Clone(o.RecordVerticalMergeSignals)
	}
	if o.Backend == nil {
		o.Backend = backend.Memory()
	}
	if o.Durability == DurabilityDefault && o.WALDir == "" && o.Backend.IsEphemeral() {
		// An ephemeral backend (memory) with no explicit durability choice and no
		// WAL dir ⇒ the in-memory engine.
		o.Durability = DurabilityEphemeral
	}
	if o.Durability != DurabilityEphemeral && o.FlushInterval == 0 {
		// A durable store with no explicit interval: flush periodically by default. Without a running
		// maintenance loop the head and WAL grow unbounded until OOM (issue 23); the previous behavior
		// silently disabled all flushing at the zero value. A negative interval still opts out.
		o.FlushInterval = int64(defaultFlushInterval)
	}
	if o.ReadOnly {
		// The maintenance loop flushes, merges, applies retention and recompresses — every one of
		// them a backend mutation. A read-only store must not run it whatever the interval says.
		o.FlushInterval = -1
	}
}

// ensure errors import is used even if validation grows later.
var _ = errors.Is

// WithMetricFloatGroups enables experimental, bit-exact per-series value compression.
func WithMetricFloatGroups() Option { return func(o *Options) { o.MetricFloatGroups = true } }

// WithMetricSeriesChunks enables bounded metric chunks with sparse-series packing at flush.
func WithMetricSeriesChunks() Option { return func(o *Options) { o.MetricSeriesChunks = true } }

// WithMetricIngestionDefaults enables chunks on durable stores and overlapping flushes on eligible
// standalone and private separate-series disk engines. Packed WAL remains standalone-only.
func WithMetricIngestionDefaults() Option {
	return func(o *Options) { o.metricIngestionDefaults = true }
}

// WithMetricAsyncPressureFlush enables bounded background pressure rotation for metric heads.
func WithMetricAsyncPressureFlush() Option {
	return func(o *Options) { o.MetricAsyncPressureFlush = true }
}

// WithMetricPackedWAL enables bounded blocks of singleton references in the standalone metric WAL.
func WithMetricPackedWAL() Option { return func(o *Options) { o.MetricPackedWAL = true } }

// WithRejectOutOfRetention enables retention-age admission for all writes.
func WithRejectOutOfRetention() Option { return func(o *Options) { o.RejectOutOfRetention = true } }
