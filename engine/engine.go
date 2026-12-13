package engine

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/diskguard"
	"github.com/oteldb/storage/internal/engineguard"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/repair"
	"github.com/oteldb/storage/internal/retention"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/pool"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

// Config configures an [Engine].
type Config struct {
	// Tenant labels engine telemetry with the public tenant ID.
	Tenant string
	// OOOWindow is a per-series lateness bound: a sample older than OOOWindow (nanoseconds) behind
	// the series' own newest admitted sample is rejected. 0 disables.
	OOOWindow int64
	// WAL, when non-nil, durably logs series and samples for crash recovery. nil is the
	// ephemeral in-memory engine.
	WAL *wal.SegmentWriter
	// Backend stores flushed parts. Required for [Engine.Flush]; nil is a head-only engine.
	Backend backend.Backend
	// Prefix is the backend key prefix under which this engine's parts are written
	// (typically "{tenant}/metrics").
	Prefix string
	// OrphanGrace is how long after its id was minted a part no index entry names is spared by the
	// orphan sweep a load runs. A part's objects are written before the index commit that names them,
	// so over a shared store an unnamed part younger than this may be another writer's flush or merge
	// still in flight. It must outlast the longest write-to-commit window, a merge sized by
	// [Config.MergeCeilingBytes] written at the backend's sustained throughput, plus the clock skew
	// between the writers of the prefix. 0 ⇒ one hour.
	OrphanGrace time.Duration
	// Now is the clock for orphan grace and background retention rewrites. nil ⇒ [time.Now].
	Now func() time.Time
	// Term reports this writer's current ownership term for Prefix — which tenure of the shard
	// this engine is writing as. It is stamped into every bucket index written, so a reader can
	// order two indexes of the same prefix even when neither the part names nor FlushedEpoch
	// moved; see [github.com/oteldb/storage/backend/bucketindex.Generation]. nil is a writer with
	// no cluster, whose generation is then a plain local counter.
	Term func() uint64
	// WriterID is this writer's stable identity — the cluster node id — under which its WAL flush
	// watermark is kept in the bucket index. It matters because that index is *shared*: over a
	// shared object store every replica of a shard commits one index object under one prefix, and
	// the watermark is a per-node count of that node's own flushes, so one scalar in a shared
	// object is meaningless to whichever node did not write it (see
	// [github.com/oteldb/storage/backend/bucketindex.WriterEpoch]).
	//
	// Empty is the anonymous writer: a single-writer engine, which keeps the sole pre-v4 slot.
	// Leaving it empty where two engines do share a prefix makes them share one slot, which is
	// the defect the slots exist to prevent.
	WriterID string
	// Obs is the observability handle (spans + metrics). nil ⇒ a no-op handle, so an engine
	// constructed without one logs/spans/counts nothing.
	Obs *obs.Obs
	// DecodeCacheBytes enables a cross-fetch cache of decoded part columns, sized to this many
	// bytes (LRU). It skips the column re-decode that the backend read cache cannot, and applies to
	// every backend (a decode is CPU even when the read is RAM-fast). Zero disables it.
	DecodeCacheBytes int64
	// MaxPartBytes caps a *flushed* part's (approximate, uncompressed) size: a flush splits its
	// output so no single part exceeds it. 0 ⇒ unlimited. A merged part is sized by
	// MergeCeilingBytes instead.
	MaxPartBytes int64
	// MergeCeilingBytes bounds stored part bytes, lowered by available disk space.
	// Zero defaults to 16 GiB; negative disables disk sealing. Memory is bounded separately.
	MergeCeilingBytes int64
	// MergeMemoryBytes bounds resident merge state, including retained output on whole-object backends.
	// Zero derives a process share; negative disables memory admission limits.
	MergeMemoryBytes int64
	// MergeConcurrency reports how many merges may run concurrently against this backend — the
	// caller's fan-out. It divides the free space, so concurrent merges cannot collectively exhaust
	// the disk, and it *caps* how many the memory budget admits. nil or ≤ 1 ⇒ no division.
	//
	// It is the ceiling on the memory side, not the divisor: [MergeMemoryBytes] decides how many
	// merges get a usable allowance, and dividing a memory budget by a number that tracks the core
	// count instead would price memory in CPUs. Nothing here *enforces* either number — that is
	// [Config.MergeAdmission]'s job, and without one this engine's merges are bounded only by how
	// many the caller starts.
	//
	// A callback because the answer moves: fan-out is bounded by the node's engine count as much as
	// by its worker limit, and engines appear lazily. Fixing it at engine creation would divide a
	// single-tenant node's disk by its core count, undoing most of the widening.
	MergeConcurrency func() int

	// MergeAdmission gates a merge on the memory it intends to hold: it is called once a merge has
	// selected its sources, with the bytes that merge may hold resident, and returns the function
	// that hands them back. A division of one budget across concurrent merges is only real if
	// something stops more than that many from starting.
	//
	// wait reports whether this caller may block for the budget. Every caller waits except the
	// maintenance loop's own merges ([MergeOptions.Background]), which run on goroutines the loop
	// must reclaim before it can service flush pressure — they take what is free and defer to the
	// next cycle otherwise. ok=false with a nil error is that deferral, not a failure.
	//
	// It is called *after* selection, so a cycle with nothing to compact never consults it at all.
	// nil admits every merge, which is the single-engine and test default.
	MergeAdmission func(ctx context.Context, bytes int64, wait bool) (release func(), ok bool, err error)
	// FlushAdmission reserves additional flush workspace; existing frozen samples stay in HeadBytes.
	// A non-nil callback enables one flush build alongside one merge build; nil retains serialized
	// maintenance. An oversized
	// flush must run alone, and the callback must release its reservation on every error.
	FlushAdmission func(ctx context.Context, bytes int64) (release func(), err error)
	// TryFlushAdmission reserves optional parallel-build workspace without waiting on a sibling.
	// It must use the same byte pool as FlushAdmission; nil keeps sequential part construction.
	TryFlushAdmission func(bytes int64) (release func(), ok bool)
	// FlushMemoryBytes targets additional flush workspace; resident head samples remain charged
	// separately in HeadBytes. Zero uses a bounded default. A single oversized identity or
	// unordered series can require a larger exclusive reservation.
	FlushMemoryBytes int64
	// AsyncPressureFlush rotates standalone disk heads in the background within one resident budget.
	AsyncPressureFlush bool
	// RelaxRawMergeDuplicateOrder allows either raw duplicate to survive ordinary background
	// compaction on standalone file stores with two pressure generations.
	RelaxRawMergeDuplicateOrder bool
	// PressureGenerations opts in to two independently built frozen generations; zero keeps one.
	PressureGenerations int

	// AggregateStats writes a per-series aggregate sidecar (count/sum/min/max) alongside each part,
	// so [Engine.AggregateRange] answers a range-covering aggregate from it without decoding the
	// value column. It costs a little storage per series; off by default. AggregateRange works
	// without it (via decoding), just without the fast path.
	AggregateStats bool
	// RecentWindow enables an in-memory recent tier (nanoseconds): the most recent flush window is
	// mirrored in RAM across flushes so a query whose [Start, End] falls inside it is answered from
	// the tier ∪ the head without decoding any file part — first-touch recent-range queries skip the
	// decode path entirely (the decode cache only helps repeats). It trades a bounded uncompressed
	// window of resident memory for that latency. 0 disables it (the default); the head is then just
	// the unflushed tail, drained on every flush as before.
	RecentWindow int64
	// DecodeMemoryBytes caps the total in-flight decoded column bytes across concurrent queries: a
	// query reserves its estimated decode footprint before reading parts and releases it when done,
	// blocking when the budget is exhausted. It bounds the query-concurrency RSS cliff (N heavy
	// queries each materializing whole columns) by serializing decode through the cap rather than
	// letting concurrency multiply resident decoded bytes. 0 ⇒ unlimited (no admission control). A
	// query larger than the whole budget runs alone (it cannot be bounded below its own footprint).
	DecodeMemoryBytes int64
	// DecodeBudget, when non-nil, is a pre-built decode-memory budget this engine reserves from
	// instead of building its own from DecodeMemoryBytes. Share one [DecodeBudget] across engines
	// (one engine per tenant) so the cap bounds the process-wide in-flight decoded bytes rather
	// than multiplying per tenant. Takes precedence over DecodeMemoryBytes.
	DecodeBudget *DecodeBudget
	// MinFreeBytes is the headroom the engine leaves unused on a backend that reports its free
	// space: a flush is refused, and the ingest path starts rejecting, once the medium holds less
	// than the pending part plus this. It leaves a merge room for its output — a merge must write
	// before it can retire the inputs it frees, so a disk at 100% cannot compact its way out. 0 ⇒
	// [diskguard.DefaultReserveBytes]; negative ⇒ the byte axis is not checked.
	MinFreeBytes int64
	// MinFreeInodes is the same headroom on the object-count axis, for a backend that reports free
	// inodes. It is checked separately because a part is many small objects: an inode table can
	// exhaust with the disk half empty, and byte accounting cannot see it. 0 ⇒
	// [diskguard.DefaultReserveInodes]; negative ⇒ the inode axis is not checked.
	MinFreeInodes int64
	// MetricBlockRows sets the row block size for metric part columns (ts/value/sf): the columns are
	// split into independently decodable blocks of this many rows, so a query can decode only the
	// blocks its matched series' row ranges touch (sub-part seek) instead of the whole column, and
	// the block boundaries drive the part's marks granules. 0 ⇒ [DefaultMetricBlockRows]. A finer
	// size skips more on sparse selectors at a small per-block header cost.
	MetricBlockRows int
	// MetricFloatGroups enables exact per-series value segments in newly written parts.
	MetricFloatGroups bool
	// MetricSeriesChunks writes bounded numeric chunks and packs adjacent one-point series at flush.
	MetricSeriesChunks bool
	// DiskSeries stores historical identities/postings in immutable per-part indexes and disables RecentWindow.
	DiskSeries bool
	// ResidentHeadBytes flushes disk-indexed heads under memory pressure. Zero uses 128 MiB.
	// One atomic caller batch may exceed the target and flushes before the next write.
	ResidentHeadBytes int64
	// HeadRotationBytes sets the active generation target in the standalone two-generation pipeline.
	// Zero derives the target from ResidentHeadBytes.
	HeadRotationBytes int64
	// SeriesCacheBytes bounds historical ID/watermark cache memory per disk-indexed engine.
	// SeparateSeries reserves one eighth each for sorted IDs and verified ID membership;
	// the rest holds watermarks.
	// Zero uses 512 MiB, allocated on demand; negative disables the cache.
	SeriesCacheBytes int64
	// SeriesContexts shares bounded immutable resource/scope payloads across engines.
	// The caller owns its separate memory budget; nil keeps per-engine ownership.
	SeriesContexts *series.Contexts
	// SeriesTemplates shares bounded fixed point attributes; the caller budgets the pool separately.
	// Nil keeps flat local tuples. Publication and canonical identities are unchanged.
	SeriesTemplates *series.AttributeTemplates
	// SeparateSeries stores immutable identity/postings deltas separately from numeric parts.
	SeparateSeries bool
	// SharedSeriesBackend permits separate series with fenced ownership on a shared durable backend.
	SharedSeriesBackend bool
	// PrivateSeriesBackend permits separate series with descriptor-aware part mirroring.
	PrivateSeriesBackend bool
	// RepairSeriesRoot restores an unavailable catalog-bound descriptor run from the shard's owners.
	RepairSeriesRoot func(context.Context, bucketindex.SeriesRoot) error
	// PackedWAL packs references to durable series into local WAL blocks.
	PackedWAL bool
	// Repair pulls a part this engine holds in its index but cannot read back from a peer that
	// still has it, and says whether the part is gone from every owner. The cluster layer supplies
	// it over its transport; a single-node store supplies one that fetches nothing and answers for
	// an owner set of one. nil concludes nothing, so an outstanding want stays outstanding. See
	// [PartFetcher].
	Repair PartFetcher
}

// PartFetcher is the repair seam to the cluster; see [bucketindex.PartFetcher].
type PartFetcher = bucketindex.PartFetcher

// FetchResult is one want's outcome from a [PartFetcher].
type FetchResult = bucketindex.FetchResult

// DefaultMetricBlockRows is the metric part block size used when [Config.MetricBlockRows] is 0. It
// is finer than the historical 8192-row granule so a sparse selector (a small fraction of a part's
// series, scattered by SeriesID hash) touches a smaller fraction of blocks.
const DefaultMetricBlockRows = 1024

// Engine is a single tenant's storage engine. Safe for concurrent use.
type Engine struct {
	retentionState retention.State
	cfg            Config
	mu             engineguard.Mutex
	// The build barrier excludes reset, prune and repair; admitted flush/merge builds take read slots.
	// Identity lifecycle precedes catalog -> writer -> reader-visible state (see ARCH.md).
	flushMu        sync.RWMutex
	identityMu     sync.RWMutex
	identityOrder  identityOrder
	activeBuilds   atomic.Int32
	flushRun       sync.Mutex
	mergeRun       sync.Mutex
	pressureSearch pressureSearchState // Owned by mergeRun.
	pressureWaiver pressureSearchState
	mergeNames     *mergePartNames // Owned by mergeRun; flush builders use their own namespaces.
	head           *head
	parts          []*part
	seriesTable    *seriesSnapshot
	// Confirmed only by a landed CAS or a loaded catalog, under state ownership.
	compactMetricMetadata bool
	metricFeatures        bucketindex.MetricFeature
	seriesBuildMu         sync.Mutex
	seriesNoGain          descriptorMergeHistory // Owned by mergeRun.
	seriesRetired         []bucketindex.SeriesRoot
	seriesIDs             *seriestable.IDCache
	verifiedIdentities    *verifiedIdentityCache
	lastMergePlan         atomic.Pointer[MergePlan]
	// tsCodec is the codec flushes and merges write the timestamp column with. It is a field, not a
	// constant, only so a test can write the [chunk.CodecDoD] parts earlier builds wrote and check
	// they merge.
	tsCodec chunk.Codec
	// mergeReadWindow is each source column's read-ahead during a merge ([block.PartReader.ColumnScan]).
	// A field for the same reason as tsCodec: a test shrinks it to span many windows on a small corpus.
	mergeReadWindow int64
	// readCompressors is the one set of decompressors every part this engine opens reads through.
	readCompressors block.ReadOption
	// idleMerges counts consecutive merges that selected nothing, so the selector can waive its
	// write-amplification guard for parts that would otherwise never merge (see pickMergeRun).
	// Written only under flushMu, which a merge holds across its whole body; atomic so
	// [Engine.MergeShape] can read it off that lock.
	idleMerges atomic.Int64
	// smallMergeTiming is owned by the numeric merge lock.
	smallMergeTiming smallMergeTiming
	// lastMergeCap is the seal threshold the most recent merge derived (0 until one has run, or when
	// sealing is disabled). [Engine.MergeShape] reports and reasons against it because deriving the
	// cap reads the backend's free space, which an introspection call must not do.
	lastMergeCap atomic.Int64
	// repairs is what repair keeps across passes: its single-flight gate, absence evidence and
	// lifetime counts.
	repairs repair.State
	// mergeRunning is true while a [Engine.MergeWith] is executing (introspection liveness; see
	// [Engine.MergeRunning]). Set/cleared around the merge, not held during it.
	mergeRunning atomic.Bool

	// mergeDeferred prioritizes engines whose selected work awaits memory or safe sample precedence.
	mergeDeferred atomic.Bool
	// conflictWarned records that a merge already warned of a policy tier it dropped for conflicting
	// with a recorded one ([compatibleTiers]); cohortsWarned, of parts recording more than one Agg
	// ([mergeCohorts]).
	conflictWarned atomic.Bool
	cohortsWarned  atomic.Bool
	// cohortTurn is where the next merge starts its round-robin over the cohorts ([cohortRun]).
	cohortTurn atomic.Uint64
	// ambiguousWarned records that a read already logged a tie of representatives of different Aggs.
	ambiguousWarned atomic.Bool
	// retiring holds parts removed from the live set by flush/merge, pending backend deletion once
	// their in-flight fetch readers drain (deferred reclamation; see reclaim.go).
	retiring []*part
	// flushing holds the sample buffers detached from the head by an in-progress flush, kept readable
	// by fetch until the flushed part is published (then cleared, atomically with adding the part) — so
	// a fetch never loses sight of records mid-flush. nil when no flush is in flight.
	flushing            map[signal.SeriesID]*sampleBuf
	flushingNext        map[signal.SeriesID]*sampleBuf
	pressureGenerations []*pressureGeneration
	// recent is the in-memory recent tier (issue #25 item 4): a read-side mirror of the most recent
	// flush window, persisted across flushes, that lets planFetch skip part decode for a query whose
	// range falls inside it. nil when [Config.RecentWindow] is 0 (disabled).
	recent    map[signal.SeriesID]*sampleBuf
	recentMin int64 // oldest ts retained in the recent tier (maxInt64 ⇒ empty ⇒ short-circuit off)
	// walB stages a logged write before it is applied (reused under e.mu). See [walBatch].
	walB     *walBatch
	parallel *parallelHead
	pressure pressurePipeline
	// flushedEpoch is the WAL flush watermark: the generation of the most recently flushed head
	// (persisted in the bucket index, under this writer's [Config.WriterID] slot). Current head
	// records are written to the WAL at flushedEpoch+1,
	// so on recovery the engine replays only WAL segments past flushedEpoch — exactly-once even when
	// the segments outlive their checkpoint (a node that stops being the shard's compaction owner
	// stops checkpointing, but its parts still arrive from the owner).
	flushedEpoch uint64
	// epochs are the named writers' WAL flush watermarks as of the index this engine last read or
	// committed, carried across its own commits so a peer's slot is never dropped by a rewrite
	// this engine makes. anonEpoch is the same for the anonymous slot, which this engine owns only
	// when [Config.WriterID] is empty.
	epochs    []bucketindex.WriterEpoch
	anonEpoch uint64
	// generation is the commit generation of the last bucket index this engine wrote, advanced on
	// every write. It is deliberately *not* reset by Reset: dropping the data does not entitle the
	// engine to write an index a replica would refuse as stale.
	generation bucketindex.Generation
	// indexed is the part set of the last bucket index this engine wrote, and removals the
	// tombstones it carried. Together they turn the next write's diff into a statement: a part
	// that was indexed and is not any more was removed *by this writer*, which is what lets a
	// replica tell a compaction from a loss.
	indexed  map[string]struct{}
	removals []bucketindex.Removal
	// wants are the repair obligations the last bucket index this engine wrote carried: parts it
	// holds an entry for but cannot read. They ride every commit like removals, and are discharged
	// only by committing a part that satisfies them (see repair.go).
	wants []bucketindex.Want
	// holes are the acknowledged losses carried in this engine's index: wants no owner could
	// supply, committed as entries with [bucketindex.Entry.Hole] set so a read, an operator and
	// the next repair pass all see them. They are kept out of e.parts — a hole names no objects
	// and there is nothing to open.
	holes []bucketindex.Entry
	// lostParts is the index's monotone data-loss counter, carried across commits and raised to a
	// rival's on rebase, so it is a cluster-visible fact and not a level a restart clears.
	lostParts uint64
	// allocated is the block high-water mark this engine last committed, carried across commits
	// and raised to a rival's on rebase for the same reason: identity must stay unique over the
	// shard's whole life, and the live set it could otherwise be derived from shrinks.
	allocated bucketindex.Block
	// established is the ownership term whose first commit has landed: until it equals the current
	// term, no commit of that tenure is allowed. See [Engine.establishTenureLocked].
	established uint64
	// catalog is the lineage catalog this engine last committed or adopted
	// ([bucketindex.Index.Catalog]): every split group's claim, kept after its members are gone.
	catalog []bucketindex.Claim
	// lineageWarned makes the warning that the catalog outgrew its target a once-per-engine one.
	lineageWarned atomic.Bool
	// pendingHoles are the losses the next commit must acknowledge. Like pendingWants they are
	// held rather than applied on the spot, so a commit that never lands leaves the want
	// outstanding instead of half-discharged.
	pendingHoles []bucketindex.Want
	// pendingWants are the ones a load discovered and the next commit must add. Keeping the
	// discovery pending rather than committing it on the spot is what makes dropping the entry and
	// recording the want one CAS commit instead of two.
	pendingWants []bucketindex.Want
	// adoptedWants are obligations handed in from outside (cluster/partsync, for parts a peer holds
	// that this index never named). Unlike pendingWants they survive a load: nothing in the index
	// implies them, so a reload would drop them before any commit could publish them.
	adoptedWants []bucketindex.Want
	// pendingBlocks are the block identities the index under construction chose for the parts that
	// do not have one yet. Applied only by the commit that lands — see [blockAssignment].
	pendingBlocks []blockAssignment
	// indexVersion is the backend version of the bucket index this engine last read or committed —
	// the token its next commit conditions on, so a rewrite that another writer got in front of is
	// refused rather than silently overwriting it (#392).
	indexVersion backend.Version
	// foreign are index entries a *concurrent* writer committed over this prefix, learned when a
	// commit lost the race and reloaded. They are carried into every later commit: this engine
	// knows nothing about those parts but must not drop them, because the entry is all that keeps
	// the part reachable. Empty for the single-writer case, which never reloads.
	foreign []bucketindex.Entry
	// foreignParts are the adopted entries' parts, opened so a query can read what the committed
	// index names. Keyed by prefix, they are deliberately *not* in e.parts: this engine does not
	// own them — it never merges, removes or deletes them — and treating them as its own would let
	// its next commit resurrect a part their writer had removed.
	foreignParts map[string]*part
	// loadErr is the error of the last index load that failed, nil once one succeeds. While it is
	// set the engine's view of the index is not the stored one, and every commit is refused.
	loadErr error
	// corruptLoads counts, per part prefix, the consecutive failed loads that found the part corrupt;
	// reaching [corruptLoadsBeforeWant] turns the part into a repair want.
	corruptLoads map[string]int
	// blockCache memoizes decoded column blocks across fetches (LRU, keyed by part/column/block); nil
	// ⇒ decode every fetch. A fetch caches only the blocks its matched series touch, so the resident
	// set is the useful blocks across live parts rather than every whole part touched.
	blockCache *blockCache
	// decPool recycles decodedPart column buffers on the no-cross-fetch-cache path: a fetch borrows
	// them to decode a part and returns them on releaseParts (safe — the merge copies values out, so
	// no result aliases them). This kills the per-query decode-buffer allocation (chunk.resize). It is
	// a GC-stable [pool.FreeList], not a sync.Pool: sync.Pool is cleared on every GC, so under
	// allocation-driven collection bursts the decode buffers lose their capacity and chunk.resize
	// reallocates from zero each fetch (the disk_io profile showed ~38 GB/35 s of resize churn).
	// FreeList entries are rooted live references, so capacity survives GC.
	decPool *pool.FreeList[decodedPart]
	// i64Res / f64Res recycle a fetched batch's result timestamp / value buffers (and the per-series
	// head/flush window buffers). They are GC-stable [sliceFreeList]s for the same reason as decPool:
	// a sync.Pool is emptied on every GC, so under allocation-driven collection the result buffers
	// lost their capacity and collect re-minted them each fetch (the ensureCap churn in the query
	// alloc profile). They are fed only when a caller calls [fetch.Batch.Release]; a caller that
	// never releases leaves them empty, so collect makes fresh slices exactly as before — the
	// default path takes nothing.
	i64Res resultFreeList[int64]
	f64Res resultFreeList[float64]
	// recycle is the shared per-engine [fetch.Batch.Release] hook (allocated once), so setting it on
	// a batch costs nothing per batch. It returns the batch's ts/value buffers to the pools above.
	recycle func(*fetch.Batch)
	// budget caps the in-flight decoded bytes across concurrent queries (Config.DecodeBudget or
	// Config.DecodeMemoryBytes); possibly shared with other engines; nil ⇒ unlimited.
	budget *DecodeBudget
	// identityDirty is set when a merge dropped rows or parts, so identities may now be dead and an
	// identity prune ([Engine.PruneIdentities]) has something to look for. Identities die no other
	// way, so an engine whose data has only grown skips even the live-set walk.
	identityDirty bool
	// space latches disk pressure: a flush that finds the backend short of bytes or inodes (or one
	// that gets ENOSPC anyway) closes the ingest path until a later flush finds room. Without it a
	// full disk is invisible — the write is acked, the flush fails, and the head grows behind it.
	space *diskguard.Guard
	// planMaps recycles the per-fetch plan maps (series identity + head/flush/recent snapshots) so a
	// fetch reuses cleared maps instead of allocating and growing fresh ones each call.
	planMaps planMapPools
}

var _ fetch.Fetcher = (*Engine)(nil)

// New returns an engine with an empty head.
func New(cfg Config) *Engine {
	if cfg.DiskSeries {
		cfg.RecentWindow = 0
		if cfg.SeriesCacheBytes == 0 {
			cfg.SeriesCacheBytes = defaultSeriesCacheBytes
		}
		if cfg.ResidentHeadBytes <= 0 {
			cfg.ResidentHeadBytes = defaultResidentHeadBytes
		}
	}
	if cfg.Obs == nil {
		cfg.Obs = obs.NewNop()
	}

	e := &Engine{
		cfg:             cfg,
		head:            newHeadWithContexts(cfg.SeriesContexts, cfg.SeriesTemplates),
		tsCodec:         chunk.CodecDoDScaled,
		mergeReadWindow: defaultMergeReadWindow,
		readCompressors: block.NewReadCompressors(),
	}
	e.space = diskguard.New(diskguard.Reserve{Bytes: cfg.MinFreeBytes, Inodes: cfg.MinFreeInodes})
	// The decode free list covers the peak in-flight decoded parts: prefetch can decode
	// prefetchConcurrency parts concurrently per fetch, and several fetches overlap, so a
	// small multiple of GOMAXPROCS bounds the live set without over-retaining. Buffers
	// beyond this are dropped (GC'd), bounding memory to ≈ cap × part-size.
	e.decPool = pool.NewFreeList[decodedPart](pool.DefaultCapacity(prefetchConcurrency * 4))
	// One shared release hook for every batch this engine produces (no per-batch closure alloc).
	e.recycle = func(b *fetch.Batch) {
		e.putI64(b.Timestamps)
		e.putF64(b.Values)
	}

	if cfg.SeparateSeries {
		e.seriesIDs = seriestable.NewIDCache(cfg.SeriesCacheBytes / 8)
		e.verifiedIdentities = newVerifiedIdentityCache(cfg.SeriesCacheBytes / 8)
	}
	if cfg.DiskSeries {
		e.head.disk = newDiskHeadStateWithCache(e.diskSeriesCacheBytes())
	}
	e.walB = newWALBatch()

	if cfg.WAL != nil {
		cfg.WAL.SetEpoch(e.flushedEpoch + 1) // first head generation
	}

	if cfg.DecodeCacheBytes > 0 {
		e.blockCache = newBlockCache(cfg.DecodeCacheBytes)
	}

	switch {
	case cfg.DecodeBudget != nil:
		e.budget = cfg.DecodeBudget
	case cfg.DecodeMemoryBytes > 0:
		e.budget = NewDecodeBudget(cfg.DecodeMemoryBytes)
	}

	if cfg.RecentWindow > 0 {
		e.recent = make(map[signal.SeriesID]*sampleBuf)
		e.recentMin = maxInt64
	}

	if (cfg.WAL != nil || cfg.AsyncPressureFlush && cfg.DiskSeries) && cfg.Term == nil && cfg.WriterID == "" {
		e.parallel = &parallelHead{}
		e.mu.EnableSharedWriters()
	}
	return e
}

// metricSignal is the signal label for this engine's observability (it is the metrics engine).
const metricSignal = "metric"

// Append ingests one sample for series s, logging to the WAL when durable. It returns
// whether the sample was accepted (false ⇒ rejected as out-of-order beyond the window).
func (e *Engine) Append(s signal.Series, ts int64, value float64) (bool, error) {
	if err := e.refuseWrite(); err != nil {
		return false, err
	}

	if err := e.flushResidentHead(); err != nil {
		return false, err
	}
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return false, err
	}
	if err := e.preloadDiskSeriesLocked([]signal.SeriesID{s.Hash()}); err != nil {
		return false, err
	}
	defer e.clearDiskPendingLocked()
	if e.cfg.WAL == nil && !e.cfg.DiskSeries {
		_, accepted, _ := e.head.append(s, ts, value, e.cfg.OOOWindow)

		return accepted, nil
	}

	defer e.walB.reset()

	if out := e.walB.admit(e.head, s.Hash(), ts, value, 1, e.cfg.OOOWindow, AppendLimits{},
		func() signal.Series { return s }); out != admitted {
		return false, nil
	}

	if err := e.flushWALLocked(false); err != nil {
		return false, err
	}

	e.walB.apply(e.head)

	return true, nil
}

// AppendBatch ingests a run of samples whose content ids are already computed (by the
// projection layer, on a reused buffer). ids[i], ts[i], values[i] describe sample i;
// materialize(i) returns sample i's full identity and is called only when its series is new
// (first sight). Its canonical hash must equal ids[i]; registration reuses that computed ID.
// A repeat series costs just a map probe and a buffer append, with no
// per-point [signal.Series] construction or hashing. Preparation can overlap other writers;
// admission, logging and publication remain ordered. limits caps cardinality and in-flight memory
// (0 fields ⇒ unlimited). It returns an
// [AppendResult] breaking accepted/rejected down by reason, so the caller can report an exact
// OTLP partial-success. sf carries each sample's lossy-sampling weight (nil ⇒ every weight is 1);
// it is non-nil only when the caller's admission layer sampled the batch. Safe for concurrent use.
func (e *Engine) AppendBatch(
	ids []signal.SeriesID, ts []int64, values, sf []float64, materialize func(i int) signal.Series, limits AppendLimits,
) (AppendResult, error) {
	if len(limits.CounterStarts) != 0 && len(limits.CounterStarts) != len(ids) {
		return AppendResult{}, errors.New("counter start timestamps do not match samples")
	}
	if err := e.refuseWrite(); err != nil {
		return AppendResult{}, err
	}

	if err := e.flushResidentHead(); err != nil {
		return AppendResult{}, err
	}
	eligible := (e.cfg.WAL != nil || e.parallel != nil) && (limits.Overflow == nil || limits.MaxSeriesSoft <= 0) &&
		len(ids) >= minPreparedBatchSamples && len(ids) <= maxPreparedBatchSamples
	if eligible && e.parallel != nil {
		return e.appendParallelPrepared(ids, ts, values, sf, materialize, limits)
	}
	if !eligible || !e.mu.TryLockWriter() {
		if eligible {
			if p := metricBatchPreparations.acquire(); p != nil {
				defer metricBatchPreparations.release(p)
				p.prepare(ids)
				return e.appendPrepared(ids, ts, values, sf, materialize, limits, p)
			}
		}
		if e.parallel != nil && e.parallel.hooks != nil && e.parallel.hooks.ordered != nil {
			e.parallel.hooks.ordered(ids)
		}
		e.mu.LockWriter()
	}
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return AppendResult{}, err
	}
	if err := e.preloadDiskSeriesLocked(ids); err != nil {
		return AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()
	// One closure for the whole run (not one per point): bi selects the current sample for
	// the lazy materializer, which fires only on a newly-seen series.
	var bi int

	mat := func() signal.Series { return materialize(bi) }

	var res AppendResult

	if e.cfg.WAL != nil || e.cfg.DiskSeries {
		defer e.walB.reset()
		limits = e.diskOverflowLimits(limits, e.walB, false)
		err := e.mu.WithReaders(func() error {
			var err error
			res, err = e.stageWALBatch(ids, ts, values, sf, materialize, limits)
			return err
		})
		if err != nil {
			return AppendResult{}, err
		}
		e.walB.apply(e.head)
		return res, nil
	}

	for i := range ids {
		bi = i
		limits.selectCounterStart(i)

		w := float64(1)
		if sf != nil {
			w = sf[i]
		}

		out, _, _, _ := e.head.appendByID(ids[i], ts[i], values[i], w, e.cfg.OOOWindow, limits, mat)
		res = res.with(out)
	}

	return res, nil
}

// MergeDeferred reports memory or sample-precedence deferral. Maintenance prioritizes a retry;
// the corresponding merge counters distinguish the causes.
func (e *Engine) MergeDeferred() bool { return e.mergeDeferred.Load() }

// HeadBytes returns the head's current buffered sample bytes — the in-flight memory measure a
// consumer compares against a per-tenant cap (see [AppendLimits.MaxInFlightBytes]) and the basis
// for a size-triggered flush.
func (e *Engine) HeadBytes() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.head.inFlightBytes()
}

// IdentityBytes returns resident identity state, historical caches and immutable part-ID filters.
// It is separate from buffered sample bytes; flushing does not reclaim historical state.
func (e *Engine) IdentityBytes() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.identityBytesLocked()
}

// Stats is an in-memory snapshot of an engine's state for introspection (no backend I/O, no decode).
type Stats struct {
	// RetainFrom is the last authorized requested cutoff; cleanup may still be pending.
	RetainFrom int64
	// RetentionBoundBy identifies the bound behind RetainFrom.
	RetentionBoundBy RetentionBound
	Series           int64 // distinct retained series (head ∪ flushed).
	// SeriesComplete is false when historical metadata prevents an exact current count.
	SeriesComplete bool
	HeadSamples    int64 // samples currently buffered in the head (unflushed)
	HeadBytes      int64 // head's buffered sample bytes (the in-flight memory measure)
	// HeadAge is how long the head has been accumulating since its last flush (0 when empty) —
	// the flush lag, which no data-time field here reports (backfill makes sample timestamps
	// useless as a measure of it).
	HeadAge time.Duration
	// IdentityBytes includes head identity state, historical caches and retained part-ID filters.
	IdentityBytes int64
	Parts         int   // flushed immutable parts
	MinTime       int64 // oldest flushed sample time (unix ns); 0 when no parts
	MaxTime       int64 // newest sample time across parts and the head (unix ns); 0 when empty
	// OutOfSpace is set while the engine refuses writes because its backend is out of bytes or
	// inodes. Reads still answer from what is on disk; it clears when a flush finds room again.
	OutOfSpace bool
	// WantedParts is the repair obligations outstanding right now: parts the index names that this
	// node cannot read and has not yet got back. Non-zero means the shard is not fully repaired.
	WantedParts int
	// Holes is the index entries that stand for an acknowledged loss rather than a part (see
	// [bucketindex.Entry.Hole]). A read overlapping one is short by whatever that part held, so a
	// hole is reported apart from Parts and never counted among them.
	Holes int
	// LostParts is the shard's monotone data-loss count as its index records it: the holes its
	// writers have ever committed, including ones since revoked. It never decreases, and every
	// owner of the shard reads the same number.
	LostParts uint64
	// IndexFenced is set while the last index load failed: the engine refuses every commit, so
	// flushes keep their samples in the head, and it retries the load until one succeeds.
	IndexFenced bool
	// IndexLoadErr is the error of the failed load behind IndexFenced, nil while not fenced.
	IndexLoadErr error
	// TenureUnestablished is set while this clustered engine holds the shard's claim but its
	// tenure's first commit has not landed: it commits nothing, so flushes keep their rows in the
	// head, and every flush and merge tries again.
	TenureUnestablished bool
}

// Stats returns an in-memory snapshot of the engine's state under a single read lock. It does no
// backend I/O and decodes nothing, so it is safe to poll at dashboard cadence without touching the
// hot path. Part byte sizes are not included (they would require backend stat calls).
func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	request := e.retentionRequest()
	s := Stats{
		RetainFrom: request.Cutoff, RetentionBoundBy: request.Bound,
		Series:         e.diskSeriesCountLocked(),
		SeriesComplete: e.diskSeriesCompleteLocked(),
		OutOfSpace:     e.space.Exhausted(),
		HeadBytes:      e.head.inFlightBytes(),
		HeadSamples:    e.head.bytes / SampleBytes,
		HeadAge:        e.head.age(),
		IdentityBytes:  e.identityBytesLocked(),
		Parts:          len(e.parts),
		WantedParts:    len(e.wants) + len(e.pendingWants) + len(e.adoptedWants),
		Holes:          len(e.holes),
		LostParts:      e.lostParts,
		IndexFenced:    e.loadErr != nil,
		IndexLoadErr:   e.loadErr,

		TenureUnestablished: e.tenureUnestablishedLocked(),
		MaxTime:             e.head.newest,
	}

	for i, p := range e.parts {
		if i == 0 || p.minTime < s.MinTime {
			s.MinTime = p.minTime
		}

		if p.maxTime > s.MaxTime {
			s.MaxTime = p.maxTime
		}
	}

	return s
}

// enginePlan is the lock-free-readable plan a fetch builds under the engine read lock: the acquired
// (ref-held) in-window parts still to read, plus each series' identity and its already-snapshotted head
// and mid-flush samples. Its [enginePlan.mergeSeries] does the part reads off the lock.
type enginePlan struct {
	selectionBudget *readbudget.Budget
	selectionBytes  int64
	diskMetadata    map[*part]map[signal.SeriesID]seriesindex.Metadata
	tryDecode       bool
	ids             []signal.SeriesID
	series          []signal.Series                  // matched-series identities, parallel to ids (zero value when absent)
	headB           map[signal.SeriesID]*fetch.Batch // head-window samples, copied under the lock
	nextFlushB      map[signal.SeriesID]*fetch.Batch
	flushB          map[signal.SeriesID]*fetch.Batch // mid-flush detached samples (not yet a part)
	recentB         map[signal.SeriesID]*fetch.Batch // recent-tier samples (the in-RAM flush window)
	liveParts       []*part
	decoded         partDecodeCache // per-fetch decode memo so each part decodes once, not once per series
	// blockReaders streams a part's matched series straight from cached column blocks (no whole-part
	// decodedPart); a part absent from the map (cache off, or a const/legacy-unblocked column) uses
	// the decoded-part path instead. Built once in planFetch.
	blockReaders map[*part]*seriesBlockReader
	engine       *Engine      // for returning pooled decode buffers on release
	budgetBytes  int64        // decode-memory budget reserved for this query; released on releaseParts
	budgetScope  *fetch.Scope // the query scope budgetBytes was charged against, if any
	// Filled serially before prefetch; immutable during prefetch and scan. Positions index the
	// sorted ids slice and parallel partRanges; nil maps leave lookups to the part index.
	partRanges    map[*part][]rowRange
	partPositions map[*part][]uint32
	partBlocks    map[*part][]int
	start, end    int64
	// memActive is the count-shaped plan's replacement for the head/flush/recent batch snapshots:
	// one existence flag per matched id (any in-memory sample in [start, end]), computed under the
	// plan lock by scanning the live buffers directly — no per-series sorted copy, no batch maps.
	// nil on a full fetch plan (which snapshots real batches instead).
	memActive []bool
	countOnly bool
	// samplesDecoded counts the samples an aggregate read decoded and folded, as opposed to answered
	// from a part's stats sidecar. It is the input quantity that explains the read's cost — the
	// emitted windows say nothing about it — and it is a plain int, not an atomic: an aggregate read
	// drains its plan on one goroutine, and the count must be free to keep in the fold loop.
	samplesDecoded int
}

// mergeSeries gathers series id's samples lock-free: each acquired part oldest→newest, then the
// mid-flush samples, then the head samples last — so on a duplicate timestamp the freshest value wins.
// decodePart returns part's decoded columns for this fetch, memoized so a part decodes once however
// many series read it. On the no-cache path it decodes only the blocks the fetch's matched series
// touch (series-skip): rangesFor gives the part's matched row runs, so a sparse selector decodes a
// fraction of the part's column blocks. With a cross-fetch cache the part decodes whole (the cache
// shares it across queries with different matched series; block-keyed caching is a follow-up).
func (p *enginePlan) decodePart(ctx context.Context, part *part) (*decodedPart, error) {
	if d, ok := p.decoded[part]; ok {
		return d, nil
	}

	ranges, err := p.rangesFor(ctx, part)
	if err != nil {
		return nil, err
	}

	d, err := p.engine.decodeOf(ctx, part, colNeed{values: true}, ranges)
	if err != nil {
		return nil, err
	}

	p.decoded[part] = d

	return d, nil
}

// rangesFor returns the row runs of the plan's matched series that part holds — the input to the
// series-skip decode. The result is the union of the part's per-series ranges; it need not be sorted
// (neededBlocks unions their blocks regardless). The budget estimate already looks these up for a
// block-sliced part, so the answer is served from that memo when it is there rather than repeating
// one index lookup per matched series.
func (p *enginePlan) rangesFor(ctx context.Context, part *part) ([]rowRange, error) {
	if rngs, ok := p.partRanges[part]; ok {
		return rngs, nil
	}

	out, _, err := p.matchingRanges(ctx, part, false)
	return out, err
}

func (p *enginePlan) matchingRanges(ctx context.Context, part *part, positions bool) ([]rowRange, []uint32, error) {
	ctx = part.reader.ReaderContext(ctx)
	out := make([]rowRange, 0) // nil means a whole-part decode, not an empty selection.
	var matched []uint32

	first, end := part.index.selectedIDRange(p.ids)
	pageEntries := indexPageEntries
	if idx := part.index.paged; positions && idx != nil && end-first < idx.n/indexPageEntries {
		// Only memoized sparse plans use fine pages; collection reuses positive and negative results.
		pageEntries = sparseIndexPageEntries
	}
	var cursor sidxPositionCursor
	for i := first; i < end; i++ {
		id := p.ids[i]
		var (
			rng rowRange
			ok  bool
			err error
		)
		if idx := part.index.paged; idx != nil {
			// IDs are sorted, so a page can serve several consecutive probes.
			_, rng, ok, err = idx.lookupPositionCursor(ctx, id, pageEntries, &cursor)
		} else {
			rng, ok, err = part.index.lookupPage(ctx, id, pageEntries)
		}
		if err != nil {
			return nil, nil, err
		}

		if ok {
			out = append(out, rng)
			if positions {
				matched = append(matched, uint32(i))
			}
		}
	}

	return out, matched, nil
}

func (p *enginePlan) lookupRange(ctx context.Context, part *part, id signal.SeriesID) (rowRange, bool, error) {
	// Callers only ask for ids selected by this plan.
	if positions, ok := p.partPositions[part]; ok {
		k, found := slices.BinarySearchFunc(positions, id, func(pos uint32, target signal.SeriesID) int {
			return p.ids[pos].Compare(target)
		})
		if !found {
			return rowRange{}, false, nil
		}
		return p.partRanges[part][k], true, nil
	}
	return part.index.lookup(ctx, id)
}

// blocksFor returns the blocks of pt that the plan's matched series span and that can hold an
// in-window sample, from the budget estimate's memo when it ran (it needs the same set to size the
// reservation) and computed otherwise — a nil budget leaves nothing memoized.
func (p *enginePlan) blocksFor(ctx context.Context, pt *part, r *seriesBlockReader, ranges []rowRange) []int {
	if blks, ok := p.partBlocks[pt]; ok {
		return blks
	}

	if pt.variable {
		blocks, _ := r.variableWindowBlocks(ctx, ranges, p.start, p.end)
		return blocks
	}
	blks, _ := windowBlocks(ranges, r.blockRows, pt.rows(), r.granules(ctx), p.start, p.end)

	return blks
}

func (p *enginePlan) mergeSeries(ctx context.Context, id signal.SeriesID) (sampleMerge, error) {
	var m sampleMerge

	for _, part := range p.liveParts {
		rng, ok, err := p.lookupRange(ctx, part, id)
		if err != nil {
			return m, err
		}

		if !ok {
			continue
		}

		// Block-sliceable part with a cache: stream the series' rows straight from cached blocks (no
		// whole-part decodedPart). Otherwise decode the part once (memoized) and slice it.
		if r := p.blockReaders[part]; r != nil {
			if err := r.addRange(ctx, rng, &m, p.start, p.end); err != nil {
				return m, err
			}

			continue
		}

		d, err := p.decodePart(ctx, part)
		if err != nil {
			return m, err
		}

		d.mergeSeriesInto(rng, &m, part.rollup, p.start, p.end)
	}

	for _, b := range p.memBatches(id) {
		if b == nil {
			continue
		}

		m.add(b.Timestamps, b.Values, b.ScaleFactors, nil, p.start, p.end)
	}

	return m, nil
}

// memSources are the plan's in-memory sample maps, oldest source first: the recent tier (already
// flushed), the mid-flush detached buffers, then the head. Every path that reads the in-memory
// tiers — the merge, the aggregate folds, the pushdown-safety and grid-sizing spans — enumerates
// them through this one accessor, so a new tier cannot be visible to some read paths and not
// others (the recent tier was invisible to every aggregate path, issue #471).
//
// The tier and the mid-flush buffers hold disjoint samples: a flush populates the tier from its
// detached buffers and clears e.flushing in the same critical section, so no sample is ever in
// both. The tier does duplicate samples that also live in a part; the merge dedups by timestamp,
// and [aggPushdownCheck] sees the resulting source overlap and takes the merging path.
func (p *enginePlan) memSources() [4]map[signal.SeriesID]*fetch.Batch {
	return [4]map[signal.SeriesID]*fetch.Batch{p.recentB, p.flushB, p.nextFlushB, p.headB}
}

// memBatches returns id's in-memory batches in [enginePlan.memSources] order; an entry is nil when
// that source holds no in-window sample for id. It returns an array, not a slice, to stay
// allocation-free on the per-series merge path.
func (p *enginePlan) memBatches(id signal.SeriesID) [4]*fetch.Batch {
	var out [4]*fetch.Batch

	for i, m := range p.memSources() {
		out[i] = m[id]
	}

	return out
}

// releaseParts releases the fetch's hold on its acquired parts, letting a retired part be reclaimed.
// acquireDecodeBudget reserves this query's estimated decode footprint from the engine's
// decode-memory budget, blocking until it fits (or admitting it alone when it exceeds the whole
// budget). It must run off the engine lock and after planFetch (it needs liveParts); releaseParts
// returns the reservation. A nil budget makes it a no-op.
//
// It fails when ctx ends first, holding nothing: the caller must releaseParts and abandon the
// query. Nothing else aborts the wait — a wait that outlasts the budget's force interval is
// admitted over the ceiling instead (counted, and logged here with the estimate that overshot it).
func (p *enginePlan) acquireDecodeBudget(ctx context.Context, r fetch.Request, need colNeed) error {
	if p.engine.budget == nil {
		return nil
	}

	est, err := p.decodeEstimate(ctx, need)
	if err != nil {
		return err
	}
	return p.reserveDecodeBudget(ctx, r, est)
}

func (p *enginePlan) reserveDecodeBudget(ctx context.Context, r fetch.Request, est int64) error {
	if p.engine.budget == nil {
		return nil
	}
	scope := r.Scope
	if scope == nil {
		scope = fetch.ScopeFrom(ctx)
	}

	p.budgetBytes = est
	p.budgetScope = scope

	var forced bool
	var err error
	if p.tryDecode {
		err = p.engine.budget.tryAcquireFor(ctx, scope, p.budgetBytes)
	} else {
		forced, err = p.engine.budget.acquireForObserved(ctx, scope, p.budgetBytes, p.engine.cfg.Obs.Memory.Decode)
	}
	if err != nil {
		// Nothing was reserved; make releaseParts a no-op on the budget rather than a double release.
		p.budgetBytes, p.budgetScope = 0, nil

		return err
	}

	if forced {
		p.engine.cfg.Obs.Fetch.ForcedAdmission(ctx, metricSignal)
		zctx.From(ctx).Warn("decode budget forced admission: waited past the force interval with no progress",
			zap.Int64("estimate_bytes", p.budgetBytes),
			zap.Int64("in_flight_bytes", p.engine.budget.inFlight()),
			zap.Bool("scoped", scope != nil),
		)
	}

	return nil
}

// decodeEstimate is the bytes this query will materialize across the parts it touches: the full ts
// column always, plus the value column (and the scale-factor column when present) when need.values.
// A decoded column is one int64/float64 per row, so 8 bytes/row/column.
//
// What a part costs depends on how it will be read. A whole-part decode is sized to the part's row
// count even for a sparse selector, so the part's rows are the honest number. A block-sliced part
// materializes only the blocks its matched series fall in — it pins each one whole until
// releaseParts, and an evicted-but-pinned block stays live, so the block is the right unit but the
// slice inside it is not (bufFreeList.get dominated the live heap under 8-way load, see
// oteldb/oteldb#1124). Charging those parts for the whole store made the estimate grow with the
// data while the footprint stayed with the query, and any query on a large store then exceeded the
// whole budget and was admitted alone — turning the ceiling into a global query lock.
//
// A block-sliced part is charged twice over, for the blocks it pins *and* for the matched rows
// inside them, because both are live at once: collect copies a series' samples into the result
// buffers while the blocks they came from are still pinned for the rest of the scan. Counting only
// the pins measured 4.9x low under 32-way load — the pins are the smaller half on a selective query
// that spans many blocks.
//
// Both halves are counted over the blocks that survive granule time pruning, which is what keeps a
// narrow query on a time-wide part from reserving the whole part.
//
// It still over-estimates elsewhere: blocks shared between concurrent fetches are counted once per
// fetch. The budget trades that extra queueing for the ceiling actually holding.
func (p *enginePlan) decodeEstimate(ctx context.Context, need colNeed) (int64, error) {
	var total int64

	ranges := make(map[*part][]rowRange, len(p.liveParts))
	positions := make(map[*part][]uint32, len(p.liveParts))
	blocks := make(map[*part][]int, len(p.liveParts))

	for _, pt := range p.liveParts {
		if p.countOnly && pt.minTime >= p.start && pt.maxTime <= p.end {
			continue
		}
		cols := int64(1) // timestamps
		if need.values {
			cols++ // values
			if pt.hasSF {
				cols++ // scale factors
			}
		}

		r := p.blockReaders[pt]
		if r == nil {
			footprint, err := p.fallbackDecodeEstimate(ctx, pt, need, cols)
			if err != nil {
				return 0, err
			}
			total += footprint
			continue
		}

		memoize := uint64(len(p.ids)) <= uint64(^uint32(0))
		rngs, matchedIDs, err := p.matchingRanges(ctx, pt, memoize)
		if err != nil {
			return 0, err
		}

		ranges[pt] = rngs
		if memoize {
			positions[pt] = matchedIDs
			total += int64(cap(matchedIDs)) * 4
		}
		if len(rngs) == 0 {
			blocks[pt] = nil
			continue
		}
		if pt.variable {
			footprint, err := p.variableDecodeEstimate(ctx, pt, rngs, need)
			if err != nil {
				return 0, err
			}
			total += footprint
			continue
		}
		blks, matched := windowBlocks(rngs, r.blockRows, pt.rows(), r.granules(ctx), p.start, p.end)
		blocks[pt] = blks

		pinned := min(int64(len(blks))*int64(r.blockRows), int64(pt.rows()))

		if p.countOnly {
			matched = 0
		}
		total += (pinned + matched) * 8 * cols
	}

	p.partRanges, p.partBlocks = ranges, blocks
	p.partPositions = positions

	return total, nil
}

// noteAmbiguous accounts the ties of representatives of different Aggs m's collect met, logging the
// first the engine sees, and reports whether there were any.
func (p *enginePlan) noteAmbiguous(ctx context.Context, m *sampleMerge) bool {
	if m.ambiguous == 0 {
		return false
	}

	p.engine.cfg.Obs.Fetch.AmbiguousTies(ctx, metricSignal, int64(m.ambiguous))

	if p.engine.ambiguousWarned.CompareAndSwap(false, true) {
		zctx.From(ctx).Warn("a read met downsample representatives of different aggregations and left some out; "+
			"nodes run different downsampling aggregations for one tenant",
			zap.String("prefix", p.engine.cfg.Prefix), zap.Int("ties", m.ambiguous))
	}

	return true
}

// releaseSeriesPins releases every block reader's per-series pins (keeping the memoized blocks
// pinned). Call it after a series' collect has copied its samples out of the merge — the views the
// pins protected are dead — so evicted blocks' buffers recirculate while the fetch is running.
func (p *enginePlan) releaseSeriesPins() {
	for _, r := range p.blockReaders {
		r.releaseSeriesPins()
	}
}

func (p *enginePlan) releaseParts() {
	p.selectionBudget.Release(p.selectionBytes)
	p.engine.budget.releaseFor(p.budgetScope, p.budgetBytes)

	// Drop the block-slice readers' remaining references on the cache blocks they viewed (the scan
	// releases per series; this sweeps the memoized leftovers). Any views are dead by now; releasing
	// lets a block the byte budget evicted mid-fetch return its buffer to the decode pool. Must run
	// before part.release below: a released part can be reclaimed (evictPrefix), which touches the
	// same entries.
	for _, r := range p.blockReaders {
		r.releasePins()
	}

	// The fetch stops drawing decode buffers here; shrink the freelist scaling back down.
	if p.blockReaders != nil && p.engine.blockCache != nil {
		p.engine.blockCache.fetchEnd()
	}

	// Return pooled decode buffers (no-cross-fetch-cache path). The merge has already copied the
	// values out into the result batches, so these slices are dead and safe to recycle. Cache-path
	// dps are not pooled (the cache owns them until reclaim), so they are skipped here.
	//
	// This MUST run before the part.release() loop below: a cache-path dp is shared with reclaim,
	// which recycles it once the part's refs reach 0. Touching dp (even reading dp.pooled) after
	// releasing the part would race that recycle; doing it while the refs are still held cannot.
	for _, dp := range p.decoded {
		if dp.pooled {
			p.engine.recycleDecoded(dp)
		}
	}

	for _, part := range p.liveParts {
		part.release()
	}

	// Recycle the per-series in-memory window buffers drawn by winBuffers. The merge has likewise
	// copied their samples out, so the backing ts/value slices are dead — returning them to the
	// engine pool is what stops the in-memory fetch path re-allocating a pair per series each fetch.
	for _, m := range p.memSources() {
		for _, b := range m {
			p.engine.putI64(b.Timestamps)
			p.engine.putF64(b.Values)
		}
	}

	// The plan maps are dead now: the returned batches copied out their identity and samples. Clear
	// and recycle the map structures so the next fetch reuses their capacity instead of re-making them.
	if p.selectionBudget != nil {
		// Disk identities are query-owned; pooled slabs must not retain historical payloads.
		clear(p.series)
		p.series = nil
		p.ids = nil
		p.memActive = nil
		p.diskMetadata = nil
	} else {
		p.engine.putSeriesSlice(p.series)
	}
	p.engine.putBatchMap(p.headB)
	p.engine.putBatchMap(p.flushB)
	p.engine.putBatchMap(p.nextFlushB)
	p.engine.putBatchMap(p.recentB)
}

// tsRun is one source's in-window, ascending samples feeding a merge. sf is nil when every weight
// is 1. The slices alias their source (a pooled decoded part, or a head/flush copy), so collect
// copies into fresh result buffers — it never returns a run's backing array.
type tsRun struct {
	ts   []int64
	vals []float64
	sf   []float64
}

func (r tsRun) weight(i int) float64 {
	if r.sf == nil {
		return 1
	}

	return r.sf[i]
}

// sampleMerge merges one series' samples from several already-sorted sources, deduplicating by
// timestamp with **freshest-wins**: sources are added oldest → newest, and on a timestamp tie the
// latest-added source's value (and weight) is kept, unless a representative takes part in the tie
// ([foldTie]). It holds the sources as zero-copy run views and merges them once in collect — no
// per-series map (which dominated the read-path allocations).
type sampleMerge struct {
	runs []tsRun // oldest → newest; a higher index wins a timestamp tie
	// layouts holds each run's source's recorded rollup: a sample it assigns a tier is that tier's
	// representative. It stays nil until a run has one, so a read of raw parts carries none.
	layouts [][]DownsampleTier
	// ambiguous counts the timestamps collect met representatives of different Aggs at ([foldTie]).
	ambiguous int
}

func (m *sampleMerge) reset() {
	clear(m.runs)
	m.runs = m.runs[:0]
	m.layouts = nil
	m.ambiguous = 0
}

// add registers a source's [start, end] window as a run. ts must be ascending; the window bounds are
// found by binary search (a no-op clip for an already-windowed head/flush source). Empty windows are
// skipped. sf carries each sample's weight (nil ⇒ every weight is 1); layout is the source's recorded
// rollup (nil for raw or unknown).
func (m *sampleMerge) add(ts []int64, values, sf []float64, layout []DownsampleTier, start, end int64) {
	lo := lowerBound(ts, start) // first i with ts[i] >= start
	hi := upperBound(ts, end)   // first i with ts[i] > end
	if lo >= hi {
		return
	}

	var sfw []float64
	if sf != nil {
		sfw = sf[lo:hi]
	}

	if m.layouts == nil && len(layout) > 0 {
		m.layouts = make([][]DownsampleTier, len(m.runs), cap(m.runs)+1)
	}

	if m.layouts != nil {
		m.layouts = append(m.layouts, layout)
	}

	m.runs = append(m.runs, tsRun{ts: ts[lo:hi], vals: values[lo:hi], sf: sfw})
}

// collect merges the runs into the result columns sorted ascending by timestamp. tsBuf/valsBuf are
// reusable destination buffers (from the engine's pool, or nil to allocate fresh); collect grows
// them to the needed size. The returned sf slice is nil when every weight is 1 (the unsampled common
// case), else len == len(ts).
func (m *sampleMerge) collect(tsBuf []int64, valsBuf []float64) (tsOut []int64, values, sf []float64) {
	return m.gather(tsBuf, valsBuf, nil)
}

// collectTagged is collect that also returns what each sample stands for; tags is nil when no sample
// is a representative.
func (m *sampleMerge) collectTagged() (tsOut []int64, values, sf []float64, tags []rollupTag) {
	tsOut, values, sf = m.gather(nil, nil, &tags)

	return tsOut, values, sf, tags
}

func (m *sampleMerge) gather(
	tsBuf []int64, valsBuf []float64, tags *[]rollupTag,
) (tsOut []int64, values, sf []float64) {
	switch len(m.runs) {
	case 0:
		return tsBuf[:0], valsBuf[:0], nil
	case 1:
		tsOut, values, sf = collectOne(m.runs[0], tsBuf, valsBuf)
		if tags != nil {
			*tags = tagSamples(tsOut, layoutOf(m.layouts, 0))
		}

		return tsOut, values, sf
	default:
		return collectMany(m.runs, m.layouts, tsBuf, valsBuf, tags, &m.ambiguous)
	}
}

// ensureCap returns s truncated to length 0 if it already has capacity n, else a fresh slice of
// capacity n. Lets a decode/merge reuse a pooled buffer while keeping exact pre-sizing.
func ensureCap[T any](s []T, n int) []T {
	if cap(s) >= n {
		return s[:0]
	}

	return make([]T, 0, n)
}

// collectOne copies a single source's run into the destination buffers, dropping any adjacent
// duplicate timestamps (keeping the last — matching the map's last-write-wins). No merge needed.
func collectOne(r tsRun, tsBuf []int64, valsBuf []float64) (tsOut []int64, values, sf []float64) {
	n := len(r.ts)
	tsOut = ensureCap(tsBuf, n)
	values = ensureCap(valsBuf, n)

	for i := range n {
		if i+1 < n && r.ts[i+1] == r.ts[i] { // keep the last of an equal-ts run
			continue
		}

		tsOut = append(tsOut, r.ts[i])
		values = append(values, r.vals[i])
		sf = appendWeight(sf, r.weight(i), len(values), n)
	}

	return tsOut, values, sf
}

// collectMany k-way-merges several sorted runs into the destination buffers, emitting each
// timestamp once and taking its value/weight from the highest-indexed (freshest) run that holds it,
// or from [foldTie] when a representative is among them. layouts is [sampleMerge.layouts]; tags,
// when non-nil, receives each emitted sample's [rollupTag]; ambiguous counts the ties of
// representatives of different Aggs.
//
// The scan finds the two smallest heads rather than just the smallest, which turns the common case
// into a copy: while the leading run's timestamps stay strictly below every other head, no other run
// can tie or win, so that whole stretch is the answer verbatim and moves in one append. Only an
// actual tie falls back to a per-row step. That matters because the fan-in is not "parts + flush +
// head" — a block-sliced part contributes one run per block ([seriesBlockReader.addRange]), so a
// two-day range over six parts arrives as ~40 runs whose stretches are hundreds of rows long. Per
// row the old O(rows × runs) scan re-derived what one comparison per stretch establishes.
func collectMany(
	runs []tsRun, layouts [][]DownsampleTier, tsBuf []int64, valsBuf []float64, tags *[]rollupTag,
	ambiguous *int,
) (tsOut []int64, values, sf []float64) {
	total := 0
	for i := range runs {
		total += len(runs[i].ts)
	}

	tsOut = ensureCap(tsBuf, total)
	values = ensureCap(valsBuf, total)

	// Per-run cursors. Sized for a block-sliced fan-in so the usual query stays off the heap.
	var curArr [64]int

	var cur []int
	if len(runs) <= len(curArr) {
		cur = curArr[:len(runs)]
	} else {
		cur = make([]int, len(runs))
	}

	for {
		lead, leadTs, rivalTs, rival := leadRun(runs, cur)
		if lead < 0 {
			break
		}

		if rival && leadTs == rivalTs {
			v, w, tag, mixed := foldTie(runs, layouts, cur, leadTs, tags != nil)
			if mixed {
				*ambiguous++
			}

			tsOut = append(tsOut, leadTs)
			values = append(values, v)
			sf = appendWeight(sf, w, len(values), total)

			if tags != nil {
				*tags = appendTag(*tags, tag, len(values), total)
			}

			continue
		}

		r, lo := &runs[lead], cur[lead]

		hi := len(r.ts)
		if rival {
			hi = lo + lowerBound(r.ts[lo:], rivalTs)
		}

		tsOut, values, sf = emitRange(r, lo, hi, tsOut, values, sf, total)
		if tags != nil {
			*tags = appendTags(*tags, r, layoutOf(layouts, lead), lo, hi, len(values), total)
		}

		cur[lead] = hi
	}

	return tsOut, values, sf
}

// leadRun returns the run holding the smallest unconsumed timestamp, that timestamp, and the
// smallest timestamp among the other runs — the exclusive bound the leader may run to unchallenged.
// lead is -1 when every run is consumed; rival is false when only the leader has rows left.
func leadRun(runs []tsRun, cur []int) (lead int, leadTs, rivalTs int64, rival bool) {
	lead = -1

	for i := range runs {
		if cur[i] >= len(runs[i].ts) {
			continue
		}

		switch t := runs[i].ts[cur[i]]; {
		case lead < 0 || t < leadTs:
			if lead >= 0 && (!rival || leadTs < rivalTs) {
				rivalTs, rival = leadTs, true
			}

			lead, leadTs = i, t
		case !rival || t < rivalTs:
			rivalTs, rival = t, true
		}
	}

	return lead, leadTs, rivalTs, rival
}

// emitRange appends r's [lo, hi) rows, which the caller has established no other run can tie or
// beat. Unweighted rows go out as a bulk copy; weights force the per-row path that materializes sf.
func emitRange(
	r *tsRun, lo, hi int, tsOut []int64, values, sf []float64, capHint int,
) ([]int64, []float64, []float64) {
	if r.sf == nil && sf == nil {
		return append(tsOut, r.ts[lo:hi]...), append(values, r.vals[lo:hi]...), nil
	}

	for k := lo; k < hi; k++ {
		tsOut = append(tsOut, r.ts[k])
		values = append(values, r.vals[k])
		sf = appendWeight(sf, r.weight(k), len(values), capHint)
	}

	return tsOut, values, sf
}

// appendWeight appends w to the lazily-materialized sf column: it stays nil until the first non-unit
// weight (backfilling 1 for the n-1 rows already emitted), keeping the unsampled path allocation-free.
// n is the result length after this append; capHint sizes the slice on first materialization.
func appendWeight(sf []float64, w float64, n, capHint int) []float64 {
	if sf == nil {
		if w == 1 {
			return nil
		}

		sf = make([]float64, n-1, capHint)
		for j := range sf {
			sf[j] = 1
		}
	}

	return append(sf, w)
}

// lowerBound returns the first index i in the ascending slice s with s[i] >= x (len(s) if none).
func lowerBound(s []int64, x int64) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < x {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}

// upperBound returns the first index i in the ascending slice s with s[i] > x (len(s) if none).
func upperBound(s []int64, x int64) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] <= x {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}

// Flush writes the head's buffered samples to a new immutable part and clears the buffers
// (the series index is retained). It is a no-op if the head holds no samples. Requires a
// [Config.Backend].
func (e *Engine) Flush(ctx context.Context) error {
	return e.observeFlush(ctx, e.flush)
}

// Reset discards all of the engine's data — the in-memory head (samples + series index)
// and every flushed part — returning it to the empty state of a freshly [New]'d engine,
// without reallocating the engine itself. It waits for an in-flight flush or merge to finish
// first, so that operation cannot publish its part into the reset engine. Flushed part objects
// are deleted from the backend so none are orphaned — except those a concurrent fetch is still
// reading, which are retired and deleted by the deferred reclaim once the reader drains. It is
// destructive (it wipes this engine's parts under [Config.Prefix]) and is meant for the ephemeral
// in-memory engine in tests and benchmarks,
// letting a long-lived engine be reused across runs. Safe for concurrent use.
func (e *Engine) Reset(ctx context.Context) error {
	if e.cfg.SeparateSeries {
		return errors.New("engine: reset of separate series storage is unsupported")
	}
	e.flushMu.Lock() // drain an in-flight flush/merge; it would otherwise publish into the empty engine
	defer e.flushMu.Unlock()

	e.mu.Lock()
	if e.cfg.Backend != nil {
		var ix *bucketindex.Index
		err := e.mu.WithReaders(func() (err error) {
			ix, _, err = bucketindex.LoadVersioned(ctx, e.cfg.Backend, e.indexKey())
			return err
		})
		if err == nil {
			err = e.validateSeriesCatalog(ix)
		}
		if err != nil {
			e.mu.Unlock()
			return err
		}
	}
	e.releasePressureGenerationsLocked()
	e.head.memory.release()
	e.head.frozenMemory.release()
	e.head = newHeadWithContexts(e.cfg.SeriesContexts, e.cfg.SeriesTemplates)
	if e.cfg.DiskSeries {
		e.head.disk = newDiskHeadStateWithCache(e.diskSeriesCacheBytes())
	}
	e.identityOrder.reset()
	e.flushing = nil        // discarded with the head: Reset drops the samples, it does not flush them
	e.identityDirty = false // nothing is left to prune
	e.clearRecent()         // else pre-Reset samples resurface on the next read

	if e.cfg.Backend == nil {
		e.parts, e.retiring = nil, nil
		e.mu.Unlock()

		return nil
	}

	e.retireLocked(e.parts)
	e.parts = nil
	for _, p := range e.foreignParts {
		p.closeReaders()
	}
	// Adopted parts are dropped, not retired: this engine does not own their objects. Reset wipes
	// the whole prefix below, which is what makes it destructive.
	e.foreign, e.foreignParts = nil, nil
	e.mu.Unlock()

	// Delete the drained parts' objects (and re-queue the ones a fetch still holds), then sweep
	// whatever is left: all part keys are "{Prefix}/{seq}/...", so the "{Prefix}/" scope catches them
	// — plus the index objects — without touching a sibling engine's keys.
	e.reclaimRetired(ctx)

	e.mu.RLock()
	pending := make([]string, 0, len(e.retiring))

	for _, p := range e.retiring {
		pending = append(pending, p.prefix+"/")
	}

	e.mu.RUnlock()

	keys, err := e.cfg.Backend.List(ctx, e.cfg.Prefix+"/")
	if err != nil {
		return errors.Wrap(err, "list parts")
	}

	for _, k := range keys {
		if slices.ContainsFunc(pending, func(p string) bool { return strings.HasPrefix(k, p) }) {
			continue // a fetch still holds this part; reclaimRetired deletes it once the reader drains
		}

		if err := e.cfg.Backend.Delete(ctx, k); err != nil && !errors.Is(err, backend.ErrNotExist) {
			return errors.Wrapf(err, "delete %q", k)
		}
	}

	return nil
}

// PartCount returns the number of flushed parts (testing/introspection).
func (e *Engine) PartCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return len(e.parts)
}

// Replay rebuilds the head from the WAL segments in dir (durable restart). It skips segments at or
// below the flush watermark recovered by [Engine.LoadParts] (call LoadParts first), so records
// already in a flushed part are not re-applied — exactly-once recovery.
// A damaged segment does not fail it: the unreadable regions are skipped, counted and logged.
func (e *Engine) Replay(ctx context.Context, dir string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	return wal.ReplayDirFrom(dir, e.flushedEpoch, e.salvageHandlers(ctx, dir))
}

// ApplyPrimary applies a write as the shard's **primary**: it runs each sample through the
// admission-checked append path (the single OOO decision for the shard, plus the cardinality
// and in-flight-memory valves from limits) and re-frames the *accepted* samples into a WAL
// payload to replicate to the secondary owners. It returns that accepted payload and an
// [AppendResult] breaking the disposition down by reason, so the clustered ingest path can
// attribute OTLP partial-success exactly like the single-node path. Because only the primary
// admission-checks and it dictates the accepted set, every replica converges on the same data
// regardless of concurrent writers. A payload that fails to decode or to log applies nothing. Safe for
// concurrent use.
func (e *Engine) ApplyPrimary(data []byte, limits AppendLimits) (accepted []byte, res AppendResult, err error) {
	if err := e.refuseWrite(); err != nil {
		return nil, AppendResult{}, err
	}

	if err := e.flushResidentHead(); err != nil {
		return nil, AppendResult{}, err
	}
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return nil, AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()

	// Decided into the staged batch, logged, then applied, as a durable AppendBatch is: an error leaves
	// the head untouched (see [walBatch]).
	defer e.walB.reset()
	limits = e.diskOverflowLimits(limits, e.walB, true)

	byID := make(map[signal.SeriesID]signal.Series)
	var hint struct {
		id               signal.SeriesID
		start, timestamp int64
	}

	// admit decides one series' run of samples. sf is the run's per-sample lossy-sampling weights, or
	// nil for an unsampled run; it is carried through to the head and back out into the replicated
	// frame, so a weight survives origin → primary → secondary rather than being silently reset to 1.
	admit := func(id signal.SeriesID, ts []int64, values, sf []float64) {
		s := byID[id] // the series record precedes its samples in the frame
		materialize := func() signal.Series { return s }

		for i := range ts {
			w := 1.0
			if sf != nil {
				w = sf[i]
			}
			limits.counterStart = 0
			if hint.start != 0 {
				if hint.id == id && hint.timestamp == ts[i] {
					limits.counterStart = hint.start
				}
				hint.start = 0
			}

			// The primary is the shard's single authority, so it makes the admission decision here;
			// secondaries apply the accepted set verbatim via ApplyReplicated.
			res = res.with(e.walB.admit(e.head, id, ts[i], values[i], w, e.cfg.OOOWindow, limits, materialize))
		}
	}

	if err := wal.Replay(data, wal.Handlers{
		OnCounterStart: func(id signal.SeriesID, start, timestamp int64) error {
			hint.id, hint.start, hint.timestamp = id, start, timestamp
			return nil
		},
		OnSeries: func(id signal.SeriesID, s signal.Series) error {
			if err := e.preloadOneDiskSeriesLocked(id); err != nil {
				return err
			}
			byID[id] = s

			return nil
		},
		OnSamples: func(id signal.SeriesID, ts []int64, values []float64) error {
			admit(id, ts, values, nil)

			return nil
		},
		OnSamplesSF: func(id signal.SeriesID, ts []int64, values, sf []float64) error {
			admit(id, ts, values, sf)

			return nil
		},
	}); err != nil {
		return nil, AppendResult{}, err
	}

	// The accepted frames are framed from the staged batch, so a sample routed to an overflow series
	// replicates under that series. Every series carries its identity: a secondary's head need not
	// hold the series the primary's already buffers.
	if err := e.flushWALLocked(true); err != nil {
		return nil, AppendResult{}, err
	}

	e.walB.apply(e.head)

	return bytes.Clone(e.walB.frames.Bytes()), res, nil
}

// ApplyReplicated applies a replicated write from the shard's primary to this secondary's head:
// it registers each series and appends its samples **verbatim** (no OOO re-check — the primary
// already decided the accepted set, the same way WAL [Engine.Replay] trusts the log), so all
// replicas hold identical data. A replica holds the unflushed head this way; after a flush the
// shared object store reconciles them. Safe for concurrent use.
func (e *Engine) ApplyReplicated(data []byte) error {
	if err := e.flushResidentHead(); err != nil {
		return err
	}
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()

	if e.cfg.DiskSeries {
		if err := e.flushResidentHeadLocked(); err != nil {
			return err
		}
		defer e.clearDiskPendingLocked()
		return e.applyDiskReplicatedLocked(data)
	}
	return wal.Replay(data, e.replayHandlers())
}

// HeadSampleCount returns the number of samples currently buffered in the head (across all
// series) — for introspection and tests (e.g. to observe replica head trimming).
func (e *Engine) HeadSampleCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	n := 0
	for _, buf := range e.head.samples {
		n += len(buf.ts)
	}

	return n
}

// SeriesCount returns distinct indexed series, including immutable parts in disk-index mode.
func (e *Engine) SeriesCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return int(e.diskSeriesCountLocked())
}

func (e *Engine) observeFlush(ctx context.Context, flush func(context.Context) (int, int64, error)) error {
	ctx = obs.WithWritePhase(e.cfg.Obs.Base(obs.WithTenant(ctx, e.cfg.Tenant)), "flush")
	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "engine.flush",
		trace.WithAttributes(attribute.String("storage.prefix", e.cfg.Prefix)))
	defer span.End()

	startNs := time.Now()
	log := zctx.From(ctx)
	log.Debug("flush requested", zap.String("prefix", e.cfg.Prefix))

	rows, written, err := flush(ctx)
	if err != nil {
		span.RecordError(err)
		log.Error("flush failed", zap.String("prefix", e.cfg.Prefix), zap.Error(err), zap.Duration("elapsed", time.Since(startNs)))

		return err
	}

	if rows > 0 {
		span.SetAttributes(attribute.Int("storage.rows", rows), attribute.Int64("storage.flush.bytes", written))
		if !e.twoPressureGenerations() {
			e.cfg.Obs.Flush.Record(ctx, metricSignal, time.Since(startNs), int64(rows), written)
		}
		log.Debug("flushed head to part",
			zap.String("prefix", e.cfg.Prefix), zap.Int("rows", rows), zap.Int64("bytes", written),
			zap.Duration("took", time.Since(startNs)))
	} else {
		log.Debug("flush produced no new parts", zap.String("prefix", e.cfg.Prefix))
	}

	return nil
}

// flush drains the head to a new immutable part, returning the rows flushed (0 ⇒ empty head). Phased
// so the part write and read-back happen off the engine lock (appends and fetches proceed), while the
// head detach and the metadata publish run under it. Only the background maintenance task (or Close)
// calls flush, so the parts mutation has a single writer.
func (e *Engine) flush(ctx context.Context) (rows int, written int64, err error) {
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", "metric"))
	phaseDone := obs.ShutdownPhase(ctx, log, "flush_admission")
	unlock, err := e.admitFlushWork(ctx)
	phaseDone(err)
	if unlock == nil {
		return 0, 0, err
	}
	defer unlock()

	return e.flushAdmitted(ctx)
}

func (e *Engine) flushAdmitted(ctx context.Context) (rows int, written int64, err error) {
	if e.twoPressureGenerations() {
		return e.runPressureGenerations(ctx, true)
	}
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", "metric"))
	phaseDone := obs.ShutdownPhase(ctx, log, "flush_snapshot")
	defer func() { phaseDone(err) }()
	// Plan (under lock): detach the head's sample buffers, keeping them readable via e.flushing so a
	// concurrent fetch never loses them.
	e.mu.Lock()

	if err := e.establishTenureLocked(ctx); err != nil {
		e.mu.Unlock()

		return 0, 0, err
	}

	if e.head.bytes > 0 {
		if err := e.checkDiskAdmissionLocked(); err != nil {
			e.mu.Unlock()
			return 0, 0, err
		}
	}
	detached, detachedBytes, detachedSince := e.head.detach()
	if detached == nil {
		e.mu.Unlock()
		e.reclaimRetired(ctx) // nothing to flush, but still sweep pending deletions

		return 0, 0, nil
	}

	if e.cfg.DiskSeries {
		e.head.freezeIdentity(e.cfg.SeriesContexts, e.cfg.SeriesTemplates)
	}
	// Checked after the detach so an empty head flushes as a no-op even while fenced, and before any
	// I/O so a writer without its tenure writes no part it could not commit.
	err = e.fenceLocked()
	if err == nil {
		err = e.tenureLocked(e.term())
	}

	if err != nil {
		e.head.reattach(detached, detachedBytes, detachedSince)
		e.mu.Unlock()

		return 0, 0, err
	}

	e.flushing = detached

	// Seal the WAL at the detach point, atomically with it: the part about to be written holds
	// exactly the samples logged so far, so the checkpoint that publishes it must discard only those
	// segments. A sample appended during the off-lock part write logs into a later segment at the
	// next generation, which this flush neither deletes nor makes replay skip.
	checkpointSeq := -1
	epoch := e.flushedEpoch + 1
	if e.cfg.WAL != nil {
		// An aborted flush may have reattached records logged in a newer generation.
		epoch = max(epoch, e.cfg.WAL.Epoch())
		var seq int
		serr := e.mu.WithReaders(func() (err error) {
			seq, err = e.cfg.WAL.Seal(epoch + 1)
			return err
		})
		if serr != nil {
			e.mu.Unlock()

			return 0, 0, e.abortFlush(ctx, detached, detachedBytes, detachedSince, errors.Wrap(serr, "seal wal"))
		}

		checkpointSeq = seq
	}

	e.mu.Unlock()

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_write_parts",
		zap.Int("detached_series", len(detached)), zap.Int64("detached_bytes", detachedBytes))
	newParts, rows, err := e.streamHead(ctx, detached)
	if err != nil || rows == 0 {
		closePartReaders(newParts)
		return 0, 0, e.abortFlush(ctx, detached, detachedBytes, detachedSince, err)
	}

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_cache_watermarks")
	if err := e.rememberFrozenWatermarks(ctx); err != nil {
		closePartReaders(newParts)
		return 0, 0, e.abortFlush(ctx, detached, detachedBytes, detachedSince, err)
	}
	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_publish_checkpoint")
	// Commit the candidate while the frozen head stays readable, then install both sides of the swap.
	// A WAL checkpoint follows only a confirmed catalog commit.
	e.mu.Lock()

	// A load that failed while the part was being written fenced the engine: the samples go back to
	// the head rather than into a part set the next reload would not keep.
	if err := e.fenceLocked(); err != nil {
		e.mu.Unlock()
		closePartReaders(newParts)

		return 0, 0, e.abortFlush(ctx, detached, detachedBytes, detachedSince, err)
	}

	next := e.parts
	for _, p := range newParts {
		next = appendPart(next, p)
	}
	epoch = max(epoch, e.flushedEpoch)
	err = e.commitIndexLocked(ctx, next, epoch, e.term(), nil)
	// Keep completed flush outputs locally even when commit confirmation fails. Their WAL
	// remains intact, and the next commit carries these same outputs rather than rewriting rows.
	e.parts, e.flushedEpoch = next, epoch
	if e.recentEnabled() {
		e.populateRecent(detached)
	}
	e.flushing = nil
	frozenMemory := e.head.frozenMemory
	e.head.frozenMemory = sampleArena{}
	e.head.detachedBytes = 0
	e.head.detachedKnown = false
	if e.head.frozen != nil {
		e.head.frozen = nil
		e.identityOrder.reset()
	} else {
		e.compactDiskHeadLocked()
	}
	if err == nil {
		err = e.checkpointLocked(checkpointSeq)
	}
	e.mu.Unlock()

	frozenMemory.release()
	e.notifyPressureProgress()
	written = partsBytes(newParts)

	if err != nil {
		return rows, written, err
	}

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_reclaim")
	e.reclaimRetired(ctx)

	return rows, written, nil
}

// abortFlush undoes the plan phase of a flush that failed before publishing a part: the detached
// buffers are folded back into the head, so the samples stay live and queryable and the WAL segments
// holding them stay in scope for the next flush's checkpoint instead of being stranded in e.flushing
// (which the next flush overwrites). It returns cause, so callers can `return e.abortFlush(…, err)`.
func (e *Engine) abortFlush(
	ctx context.Context,
	detached map[signal.SeriesID]*sampleBuf,
	detachedBytes int64,
	detachedSince time.Time,
	cause error,
) error {
	if ctx.Err() != nil {
		ctx = obs.WithShutdown(ctx)
	}
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", "metric"))
	done := obs.ShutdownPhase(ctx, log, "flush_rollback")
	defer done(nil)
	e.space.Observe(cause)

	e.mu.Lock()
	defer e.mu.Unlock()

	e.head.reattach(detached, detachedBytes, detachedSince)
	e.flushing = nil

	return cause
}

// checkpointLocked retires only the prefix sealed by a durably committed flush. Caller holds e.mu.
func (e *Engine) checkpointLocked(checkpointSeq int) error {
	if e.cfg.WAL != nil && checkpointSeq >= 0 {
		return e.mu.WithReaders(func() error { return e.cfg.WAL.CheckpointThrough(checkpointSeq) })
	}
	return nil
}

// decodeOf decodes p through the cross-fetch decode cache when enabled: a hit returns the shared
// (immutable) decoded columns; a miss decodes and caches them. Without a cache it decodes plainly.
func (e *Engine) decodeOf(ctx context.Context, p *part, need colNeed, ranges []rowRange) (*decodedPart, error) {
	// Borrow a pooled decodedPart (a reclaimed part's recycled buffers when available); the fetch
	// returns it on releaseParts. The merge copies values out, so the buffers are free to reuse once
	// the fetch ends. Get returns nil when empty — allocate then. ranges (the matched series' row
	// runs) lets the decode skip the part's untouched blocks; nil ranges decodes the whole part.
	dp := e.decPool.Get()
	if dp == nil {
		dp = &decodedPart{}
	}

	var err error

	switch {
	case ranges == nil:
		// The whole-part convention is resolved here, above both decode implementations: neither is
		// then free to interpret nil, and a block-selecting implementation cannot silently return
		// buffers it never filled.
		dp, err = p.decodeInto(ctx, dp, need)
	case e.blockCache != nil:
		// Cross-fetch block cache: assemble the matched blocks from the cache (decoding+caching the
		// misses), so a column is decoded once across fetches and only for the blocks it touches.
		err = e.assembleFromBlocks(ctx, dp, p, need, ranges)
	default:
		// No cache: decode the matched blocks fresh into the pooled buffers each fetch.
		dp, err = p.decodeRangesInto(ctx, dp, need, ranges)
	}

	if err != nil {
		e.recycleDecoded(dp)

		return nil, err
	}

	dp.pooled = true

	return dp, nil
}

// recycleDecoded returns a decodedPart's column buffers to the decode pool (capacity preserved,
// contents discarded) for the next decode to reuse. Only call it on a dp no fetch can still be
// reading: a pool-path dp on releaseParts, or a cache dp whose part has been reclaimed (refs == 0).
func (e *Engine) recycleDecoded(dp *decodedPart) {
	if dp == nil {
		return
	}

	dp.pooled = false
	dp.haveValues = false
	dp.ts, dp.vals, dp.sf = dp.ts[:0], dp.vals[:0], dp.sf[:0]
	e.decPool.Put(dp)
}

// prefetchConcurrency bounds the parallel part decodes a single fetch's prefetch issues.
const prefetchConcurrency = 8

// prefetch concurrently decodes (and caches) the parts this fetch will actually touch — those
// holding at least one matched series — so the per-part backend reads and decodes overlap instead
// of running sequentially as the merge first reaches each part. It is a no-op without a decode
// cache or with fewer than two parts to touch (the lazy path is already optimal). Best-effort: a
// decode error here is ignored; the merge re-decodes and surfaces it.
func (e *Engine) prefetch(ctx context.Context, plan *enginePlan) {
	if e.blockCache == nil || len(plan.liveParts) < 2 {
		return
	}

	var todo []*part

	for _, pt := range plan.liveParts {
		if ranges, ok := plan.partRanges[pt]; ok {
			if len(ranges) > 0 {
				todo = append(todo, pt)
			}
			continue
		}

		// Best-effort membership probe: an index read error here includes the part anyway — the
		// warm/decode below (and ultimately the merge) surfaces any real failure.
		touched := false

		for _, id := range plan.ids {
			ok, err := pt.index.has(ctx, id)
			if err != nil || ok {
				touched = true

				break
			}
		}

		if touched {
			todo = append(todo, pt)
		}
	}

	if len(todo) < 2 {
		return
	}

	sem := make(chan struct{}, prefetchConcurrency)

	var wg sync.WaitGroup

	for _, pt := range todo {
		wg.Add(1)
		sem <- struct{}{}

		go func(p *part) {
			defer wg.Done()
			defer func() { <-sem }()

			// Warm only the blocks this fetch's matched series touch. A block-sliceable part decodes
			// its blocks straight into the cache (no whole-part buffer); otherwise fall back to the
			// decoded-part path and return the throwaway buffer to the pool.
			ranges, err := plan.rangesFor(ctx, p)
			if err != nil {
				return // best-effort: the merge re-reads and surfaces it
			}

			if r := plan.blockReaders[p]; r != nil {
				_ = r.warm(ctx, plan.blocksFor(ctx, p, r, ranges))

				return
			}

			dp, err := e.decodeOf(ctx, p, colNeed{values: true}, ranges)
			if err == nil {
				e.recycleDecoded(dp)
			}
		}(pt)
	}

	wg.Wait()
}

// acquireWindowParts acquires every live part overlapping [start, end] into the plan (time-pruning
// the rest) and, when withReaders and the block cache is on, builds a per-part block reader for
// each block-sliceable part. Existence planning passes false; Count adds timestamp-only readers
// after planning, while Series remains index-only. Caller holds e.mu.
func (e *Engine) acquireWindowParts(p *enginePlan, start, end int64, withReaders bool) {
	readable := e.readablePartsLocked()

	if withReaders && e.blockCache != nil {
		p.blockReaders = make(map[*part]*seriesBlockReader, len(readable))
		// Registered until releaseParts (which keys off p.blockReaders != nil), scaling the decode
		// freelists with fetch concurrency.
		e.blockCache.fetchStart()
	}

	for _, pt := range readable {
		if pt.maxTime < start || pt.minTime > end { // time-prune
			continue
		}

		pt.acquire()
		p.liveParts = append(p.liveParts, pt)

		if p.blockReaders != nil {
			if br := e.newSeriesBlockReader(pt); br != nil {
				p.blockReaders[pt] = br
			}
		}
	}
}

// planFetch selects and acquires the in-window parts and snapshots each series' head + mid-flush
// samples and identity — all under the lock — so the part reads run lock-free. Caller holds e.mu (read
// lock). The acquired parts must be released with releaseParts.
func (e *Engine) planFetch(ids []signal.SeriesID, r fetch.Request) *enginePlan {
	p := &enginePlan{
		ids:     ids,
		series:  e.getSeriesSlice(len(ids)),
		headB:   e.getBatchMap(len(ids)),
		flushB:  e.getBatchMap(len(ids)),
		decoded: make(partDecodeCache),
		engine:  e,
		start:   r.Start,
		end:     r.End,
	}

	// The recent tier short-circuit: when the query range falls inside the tier's window, the tier ∪
	// the mid-flush buffers ∪ the head cover it entirely, so no part is acquired or decoded.
	if e.cfg.DiskSeries || !e.recentEnabled() || r.Start < e.recentMin {
		e.acquireWindowParts(p, r.Start, r.End, true)
	}

	for i, id := range ids {
		if s, ok := e.head.getIdentity(id); ok {
			p.series[i] = s
		}

		if e.recentEnabled() {
			if rb := bufBatch(e.recent[id], id, p.series[i], r.Start, r.End, e); rb != nil {
				if p.recentB == nil {
					p.recentB = e.getBatchMap(len(ids))
				}

				p.recentB[id] = rb
			}
		}

		if hb := e.head.batch(id, r.Start, r.End, e); hb != nil {
			p.headB[id] = hb
		}

		if buf := e.flushing[id]; buf != nil {
			if fb := bufBatch(buf, id, p.series[i], r.Start, r.End, e); fb != nil {
				p.flushB[id] = fb
			}
		}
		if buf := e.flushingNext[id]; buf != nil {
			if fb := bufBatch(buf, id, p.series[i], r.Start, r.End, e); fb != nil {
				if p.nextFlushB == nil {
					p.nextFlushB = e.getBatchMap(len(ids))
				}
				p.nextFlushB[id] = fb
			}
		}
	}

	return p
}

// planExistence is [Engine.planFetch] for count-shaped reads, which need only per-series
// *existence* in the window: instead of snapshotting a sorted per-series copy of every head/flush/
// recent buffer into batch maps and materializing the full identity slab (fetch-shaped state a
// count never reads — under concurrent broad counts those slabs alone were the top live-heap
// entry), it computes one in-memory existence flag per matched id by scanning the live buffers
// directly under the lock. Identity is snapshotted only when the caller groups by it (CountBy).
// Parts are acquired without readers; Count adds timestamp-only readers after planning.
// Caller holds e.mu (read lock); release with releaseParts as usual.
func (e *Engine) planExistence(ids []signal.SeriesID, r fetch.Request, withIdentity bool) *enginePlan {
	p := &enginePlan{
		ids:       ids,
		decoded:   make(partDecodeCache),
		engine:    e,
		start:     r.Start,
		end:       r.End,
		memActive: make([]bool, len(ids)),
	}

	if withIdentity {
		p.series = e.getSeriesSlice(len(ids))
	}

	// The recent tier short-circuit, as in planFetch: a window inside the tier is fully covered by
	// the in-memory buffers, so no part is acquired or decoded.
	if e.cfg.DiskSeries || !e.recentEnabled() || r.Start < e.recentMin {
		e.acquireWindowParts(p, r.Start, r.End, false)
	}

	recent := e.recentEnabled()

	for i, id := range ids {
		if withIdentity {
			if s, ok := e.head.getIdentity(id); ok {
				p.series[i] = s
			}
		}

		p.memActive[i] = bufHasInWindow(e.head.samples[id], r.Start, r.End) ||
			bufHasInWindow(e.flushing[id], r.Start, r.End) ||
			bufHasInWindow(e.flushingNext[id], r.Start, r.End) ||
			(recent && bufHasInWindow(e.recent[id], r.Start, r.End))
	}

	return p
}

// bufHasInWindow reports whether buf holds any sample in [start, end]. The buffer may be unsorted
// (head buffers sort lazily on read), so this is a linear scan — but it copies and sorts nothing,
// which is the point: existence is the only thing a count needs from the in-memory tiers.
func bufHasInWindow(buf *sampleBuf, start, end int64) bool {
	if buf == nil {
		return false
	}

	for _, ts := range buf.ts {
		if ts >= start && ts <= end {
			return true
		}
	}

	return false
}

// replayHandlers returns the WAL handlers that rebuild the head from logged records — registering
// each series and appending its samples (plain or scale-factor-carrying) verbatim. Shared by the
// durable-restart [Engine.Replay] and the trusting [Engine.ApplyReplicated]. The caller holds e.mu.
func (e *Engine) replayHandlers() wal.Handlers {
	var encoded []byte
	return wal.Handlers{
		OnSeries: func(id signal.SeriesID, s signal.Series) error {
			if e.cfg.DiskSeries {
				if err := e.replayResidentGuard(0); err != nil {
					return err
				}
				e.preloadAuthoritativeSeriesLocked(id)
			}
			if e.cfg.SeparateSeries && e.fixedHeadRotation() && !e.head.series.Has(id) && e.head.seriesState(id).historical {
				encoded = s.AppendHashInput(encoded[:0])
				if signal.HashBytes(encoded) == id {
					e.head.registerEncoded(id, encoded)
				} else {
					e.head.registerSeries(s)
				}
			} else {
				e.head.registerSeries(s)
			}
			e.clearDiskPendingLocked()

			return nil
		},
		OnSamples: func(id signal.SeriesID, ts []int64, values []float64) error {
			if err := e.replayResidentGuard(len(ts)); err != nil {
				return err
			}
			e.head.replaySamples(id, ts, values)

			return nil
		},
		OnSamplesSF: func(id signal.SeriesID, ts []int64, values, sf []float64) error {
			if err := e.replayResidentGuard(len(ts)); err != nil {
				return err
			}
			e.head.replaySamplesSF(id, ts, values, sf)

			return nil
		},
	}
}

// getI64 returns a reusable []int64 (len 0) from the pool, or nil when the pool is empty — so a
// caller that never releases makes fresh slices (no behavior change). The caller appends into it.
func (e *Engine) getI64() []int64 { return e.i64Res.get() }

// getF64 is [Engine.getI64] for float64 value buffers.
func (e *Engine) getF64() []float64 { return e.f64Res.get() }

// putI64 returns a buffer to its pool (only meaningfully reused if it has capacity). This is the
// opt-in Release path, never the default.
func (e *Engine) putI64(s []int64) { e.i64Res.put(s) }

// putF64 is [Engine.putI64] for float64 value buffers.
func (e *Engine) putF64(s []float64) { e.f64Res.put(s) }

// term is this writer's ownership term, or 0 with no cluster to ask.
func (e *Engine) term() uint64 {
	if e.cfg.Term == nil {
		return 0
	}

	return e.cfg.Term()
}
