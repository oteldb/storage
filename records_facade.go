package storage

import (
	"bytes"
	"context"
	"slices"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/parallel"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/tenant"
)

func newRecordReadAdmission(configured, perQuery int64) *readbudget.Budget {
	if configured == 0 && perQuery > 0 {
		configured = 2 * readbudget.ProcessShare(0)
	}
	return readbudget.New(configured)
}

// fetchByEquality fetches every record whose byte column equals value from f, pruned by that
// column's per-part equality bloom. It is the shared body of the by-id lookups ([Storage.Trace],
// [Storage.LogsForTrace]): an operator-free equality Condition carrying the serializable Equal hint.
func (s *Storage) fetchByEquality(
	ctx context.Context, f fetch.Fetcher, sig signal.Signal, column string, value []byte,
) ([]*fetch.Batch, error) {
	want := bytes.Clone(value)
	cond := fetch.Condition{
		Column: column,
		Match:  func(v signal.Value) bool { return bytes.Equal(v.Str(), want) },
		Equal:  &fetch.EqualMatcher{Name: column, Value: string(want)},
	}

	it, err := f.Fetch(ctx, fetch.Request{
		Signal: sig, Start: 0, End: 1<<63 - 1,
		Conditions: []fetch.Condition{cond}, AllConditions: true,
	})
	if err != nil {
		return nil, err
	}

	return fetch.Drain(ctx, it)
}

// The logs and traces facades are structurally identical — both are record signals over
// recordengine — so their write and read paths share these helpers, parameterized by the signal's
// projector and engine accessors. Only the schema (carried by the engine) and the projector differ.

// recordProjector projects a signal's ingest batch, calling emit once per stream and returning the
// total record count (it wraps log.Project / trace.Project).
type recordProjector func(emit func(*recordengine.Batch)) int

// recordEngineCached returns the cached record engine for a tenant in m, creating it (with a WAL
// when [Options.WALDir] is set, and the optional side store from newSide) on first use. The caller
// holds s.tmu. Shared by the logs/traces/profiles *EngineFor constructors, which differ only in the
// tenant map, key-prefix suffix, schema, and side store.
func (s *Storage) recordEngineCached(
	m map[signal.TenantID]*recordengine.Engine, tid signal.TenantID, sig signal.Signal, suffix string,
	schema *recordengine.Schema, newSide func() recordengine.SideStore,
) (*recordengine.Engine, error) {
	if e := m[tid]; e != nil {
		return e, nil
	}

	prefix := string(s.normalizeTenant(tid)) + suffix
	if err := checkEnginePrefix(prefix); err != nil {
		return nil, err
	}

	w, err := s.walFor(prefix)
	if err != nil {
		return nil, err
	}

	var side recordengine.SideStore
	if newSide != nil {
		side = newSide()
	}

	tenantKey := s.normalizeTenant(tenantOfShard(tid))
	limits := s.tenant.Resolve(tenantKey).Limits
	var logMerge recordengine.LogMergeConfig
	if sig == signal.Log && (s.opts.LogMergeTenant == "" || tenantKey == s.opts.LogMergeTenant) {
		logMerge = s.opts.LogMerge
	}
	e := recordengine.New(recordengine.Config{
		Tenant:            string(tenantOfShard(tid)),
		Schema:            schema,
		OOOWindow:         s.opts.OOOWindow,
		Backend:           s.backendFor(tid),
		Prefix:            prefix,
		Term:              s.termFor(tid),
		WriterID:          s.writerID(),
		SideStore:         side,
		WAL:               w,
		Obs:               s.obs,
		Signal:            sig.String(),
		MaxPartBytes:      partSizeOrDefault(limits.MaxPartSize),
		MergeCeilingBytes: limits.MaxMergePartSize,
		LogMerge:          logMerge,
		MergeMemoryBytes:  s.mergeMemoryBytes(),
		ReadAdmission:     s.recordReadAdmission,
		ScanCache:         s.recordDecodeCache,
		FlushAdmission:    s.flushAdmission(),
		MergeConcurrency:  s.mergeConcurrency,
		VerticalMerge:     s.hybridRecordMerge(sig),
		MergeAdmission:    s.admitMerge,
		MinFreeBytes:      s.opts.MinFreeBytes,
		MinFreeInodes:     s.opts.MinFreeInodes,
		OrphanGrace:       s.opts.OrphanGrace,
		// ZSTD-compress compacted parts: record byte columns are dict-coded but not entropy-coded, so
		// the cold, long-lived data is otherwise stored far larger than necessary (≈10× on logs).
		// Flushes stay codec-only, so ingest is unaffected.
		MergeCompression:      compress.AlgorithmZSTD,
		MergeCompressionLevel: compress.LevelBest,
		Repair:                s.recordRepairerFor(tid, prefix),
	})
	m[tid] = e

	return e, nil
}

func (s *Storage) hybridRecordMerge(sig signal.Signal) bool {
	return slices.Contains(s.opts.RecordVerticalMergeSignals, sig)
}

// writeRecords is the shared body of the record-signal ingest methods ([Storage.WriteLogs],
// [Storage.WriteTraces], [Storage.WriteProfiles]): the handle-state gate, then the clustered or
// local write path. op names the operation in a refusal.
func (s *Storage) writeRecords(
	ctx context.Context, sig signal.Signal, op string, project recordProjector, engineFor recordEngineFunc,
) (Accepted, error) {
	if s.closed.Load() {
		return Accepted{}, errors.Wrap(ErrClosed, op)
	}

	if s.opts.ReadOnly {
		return Accepted{}, errors.Wrap(ErrReadOnly, op)
	}

	if s.cluster != nil {
		return s.writeRecordsClustered(ctx, sig, project)
	}

	return s.writeRecordsLocal(ctx, sig, project, engineFor)
}

// recordEngineFunc is the engine accessor passed to [Storage.writeRecordsLocal].
type recordEngineFunc func(signal.TenantID) (*recordengine.Engine, error)

// writeRecordsLocal ingests a projected record batch into per-tenant engines (single-node path),
// deriving the tenant from each stream's Resource+Scope and returning OTLP partial-success counts.
func (s *Storage) writeRecordsLocal(
	ctx context.Context, sig signal.Signal, project recordProjector, engineFor recordEngineFunc,
) (Accepted, error) {
	var (
		rej        rejectTally
		firstErr   error
		lastTenant signal.TenantID
		lastEng    *recordengine.Engine
		lastAdmit  *tenantAdmission
		lastLimits tenant.Limits
		lastFloor  writeTimeFloor
	)

	emitted := project(func(b *recordengine.Batch) {
		if firstErr != nil {
			return
		}

		id := b.Identity()
		tid := s.tenantFor(id.Resource, id.Scope)
		if tenantReserved(tid) {
			rej.reserved += int64(b.Len())

			return
		}

		if lastEng == nil || tid != lastTenant {
			eng, err := engineFor(tid)
			if err != nil {
				firstErr = err

				return
			}

			lastTenant, lastEng = tid, eng
			lastAdmit = s.admissionFor(tid)
			policy := s.tenant.Resolve(s.normalizeTenant(tid))
			lastLimits = policy.Limits
			lastFloor = s.writeTimeFloor(policy.Retention, sig)
		}

		// Admission (same valves as metrics, no sampling — dropping a log/span breaks a
		// stream/trace): the ingest-rate valve sheds a whole over-budget stream batch; cardinality
		// and in-flight-memory limits are enforced per record inside the engine.
		if !lastAdmit.allowRate(lastLimits, b.ByteSize(), s.now()) {
			rej.rate += int64(b.Len())
			lastAdmit.addRate(int64(b.Len()))

			return
		}

		// AppendBatch can also fail when a WAL is wired (a backend/fs write error).
		res, err := lastEng.AppendBatch(b, recordengine.AppendLimits{
			MaxSeries:        lastLimits.MaxSeries,
			MaxInFlightBytes: lastLimits.MaxInFlightBytes,
			MinTimestamp:     lastFloor.timestamp, EnforceMinTimestamp: lastFloor.enabled,
		})
		if err != nil {
			firstErr = err

			return
		}

		rej.ooo += int64(res.RejectedOOO)
		rej.retention += int64(res.RejectedRetention)
		rej.cardinality += int64(res.RejectedCardinality)
		rej.inflight += int64(res.RejectedBytes)
		lastAdmit.record(int64(res.Accepted), int64(res.RejectedOOO), int64(res.RejectedCardinality), int64(res.RejectedBytes))
		lastAdmit.addRetention(int64(res.RejectedRetention))
		s.pokeFlush(lastEng)
	})

	if firstErr != nil {
		return Accepted{}, firstErr
	}

	total := rej.total()
	accepted := int64(emitted) - total
	s.emitAdmission(ctx, sig, accepted, rej, 0, 0) // records are not sampled

	return Accepted{Accepted: accepted, Rejected: total, RejectedReason: rej.reason()}, nil
}

// writeRecordsClustered frames each tenant's streams+records as a WAL payload and routes it to the
// tenant's ring primary (primary-authoritative replication); the reject count flows back.
func (s *Storage) writeRecordsClustered(ctx context.Context, sig signal.Signal, project recordProjector) (Accepted, error) {
	// The ingest-rate valve is applied at the origin (per real tenant, like the single-node path);
	// cardinality and in-flight memory are head-enforced by the shard primary in primaryWrite.
	var (
		lastTenant signal.TenantID
		lastAdmit  *tenantAdmission
		lastLimits tenant.Limits
		haveTenant bool
		reserved   int64
	)

	frames := cluster.FrameRecords(cluster.RecordProjector(project), s.cluster.shardCount(), s.opts.Tenant,
		func(tid signal.TenantID, b *recordengine.Batch) bool {
			if tenantReserved(tid) {
				reserved += int64(b.Len())

				return false
			}

			if !haveTenant || tid != lastTenant {
				lastTenant, haveTenant = tid, true
				lastAdmit = s.admissionFor(tid)
				lastLimits = s.tenant.Resolve(tid).Limits
			}

			if lastAdmit.allowRate(lastLimits, b.ByteSize(), s.now()) {
				return true
			}

			lastAdmit.addRate(int64(b.Len()))

			return false // whole over-budget stream batch shed before framing
		})

	byShard, emitted, rateRejected := frames.Shards, frames.Emitted, int64(frames.Shed)

	// Each shard routes to its own ring primary independently; fan the routes out under a bound
	// rather than paying the sum of per-primary round-trips. Order-independent: results accumulate
	// into per-index slots.
	type route struct {
		key     signal.TenantID
		payload []byte
	}

	routes := make([]route, 0, len(byShard))
	for sk, payload := range byShard {
		routes = append(routes, route{sk, payload})
	}

	rejects := make([]cluster.Reject, len(routes))
	errs := make([]error, len(routes))

	parallel.ForEach(len(routes), clusterWriteFanOut, func(i int) {
		rej, err := s.routeToPrimary(ctx, sig, string(routes[i].key), routes[i].payload)
		if err != nil {
			errs[i] = err

			return
		}

		rejects[i] = rej
	})

	// Combine the origin rate rejections with each primary's per-reason breakdown.
	rej := rejectTally{rate: rateRejected - reserved, reserved: reserved}
	for _, r := range rejects {
		rej.ooo += int64(r.OOO)
		rej.retention += int64(r.Retention)
		rej.cardinality += int64(r.Cardinality)
		rej.inflight += int64(r.InFlight)
	}

	keys := make([]signal.TenantID, len(routes))
	for i, r := range routes {
		keys[i] = r.key
	}

	primaryRejected := rej.ooo + rej.cardinality + rej.inflight + rej.retention
	failed := routeFailures(frames.Counts, keys, errs)
	s.emitRouted(ctx, sig, int64(emitted-frames.Shed)-primaryRejected-failed, primaryRejected, failed)

	for _, err := range errs { // surface the first error deterministically (by route index)
		if err != nil {
			return Accepted{Accepted: int64(emitted) - rej.total(), Rejected: rej.total()}, err
		}
	}

	total := rej.total()
	accepted := int64(emitted) - total
	s.emitAdmission(ctx, sig, accepted, rej, 0, 0)

	return Accepted{Accepted: accepted, Rejected: total, RejectedReason: rej.reason()}, nil
}

// recordFetcher builds a record signal's read seam over the named tenants: owner-aware in cluster
// mode (via clusterFor), else the local engines (snapshot for all tenants, lookup for named ones).
// Multi-tenant reads concatenate (records are append-only and column-shaped, not ts-deduped).
func (s *Storage) recordFetcher(
	sig signal.Signal,
	tenants []signal.TenantID,
	snapshot func() map[signal.TenantID]*recordengine.Engine,
	lookup func(signal.TenantID) (*recordengine.Engine, bool),
	clusterFor func(signal.TenantID) fetch.Fetcher,
) fetch.Fetcher {
	if s.closed.Load() {
		return fetch.Merge()
	}

	var bound []signal.TenantID
	seed := func(f fetch.Fetcher) fetch.Fetcher {
		return seedFetcher{
			inner: s.retainedQuery(sig, bound, f), obs: s.obs, maxQueryBytes: s.maxQueryBytes, signal: sig.String(),
		}
	}

	if s.cluster != nil && len(tenants) > 0 {
		fetchers := make([]fetch.Fetcher, 0, len(tenants))
		for _, t := range tenants {
			fetchers = append(fetchers, s.retainedFetcher(sig, t, clusterFor(t)))
			bound = append(bound, t)
		}

		return seed(oneOrConcat(fetchers))
	}

	var fetchers []fetch.Fetcher

	if len(tenants) == 0 {
		for tid, eng := range snapshot() {
			fetchers = append(fetchers, s.retainedFetcher(sig, tid, s.gapGuarded(sig, tid, eng, nil)))
			bound = append(bound, tid)
		}
	} else {
		for _, t := range tenants {
			tid := s.normalizeTenant(t)
			if e, ok := lookup(tid); ok {
				fetchers = append(fetchers, s.retainedFetcher(sig, tid, s.gapGuarded(sig, tid, e, nil)))
				bound = append(bound, tid)
			}
		}
	}

	return seed(oneOrConcat(fetchers))
}

// oneOrConcat returns an empty fetcher, the single child, or a concatenating fetcher.
func oneOrConcat(fetchers []fetch.Fetcher) fetch.Fetcher {
	switch len(fetchers) {
	case 0:
		return fetch.Merge()
	case 1:
		return fetchers[0]
	default:
		return concatFetcher(fetchers)
	}
}

// recordSeries is the shared body of [Storage.LogSeries] and [Storage.TraceSeries]; op names the
// call in a refusal.
func (s *Storage) recordSeries(
	ctx context.Context, sig signal.Signal, op string, lookup func(signal.TenantID) (*recordengine.Engine, bool),
	t signal.TenantID, matchers []fetch.Matcher, start, end int64,
) ([]signal.Series, error) {
	if s.closed.Load() {
		return nil, errors.Wrap(ErrClosed, op)
	}

	tid := s.normalizeTenant(t)

	if s.cluster != nil {
		return s.clusterSeries(ctx, sig, tid, matchers, start, end)
	}

	eng, ok := lookup(tid)
	if !ok {
		return nil, nil
	}

	if err := s.answerLocally(ctx, rpcOpSeries, sig, tid, eng, start, end); err != nil {
		return nil, err
	}

	return eng.Series(matchers, start, end), nil
}

// recordKeys is the shared body of [Storage.LogKeys] and [Storage.TraceKeys]; op names the call in a
// refusal.
func (s *Storage) recordKeys(
	ctx context.Context, sig signal.Signal, op string, lookup func(signal.TenantID) (*recordengine.Engine, bool),
	t signal.TenantID, start, end int64,
) (_ []KeyInfo, rerr error) {
	ctx, span := s.obs.Tracer.Start(ctx, "storage.keys")
	defer span.End()
	defer func() { recordKeysError(span, rerr) }()
	span.SetAttributes(attribute.String("storage.signal", sig.String()))
	if s.closed.Load() {
		return nil, errors.Wrap(ErrClosed, op)
	}

	tid := s.normalizeTenant(t)

	if s.cluster != nil {
		raw, err := s.clusterKeys(ctx, sig, tid, start, end)
		if err != nil {
			return nil, err
		}

		return keyInfosFromCluster(raw), nil
	}

	_, lookupSpan := s.obs.Tracer.Start(ctx, "storage.keys.lookup")
	eng, ok := lookup(tid)
	lookupSpan.SetAttributes(attribute.Bool("storage.engine_found", ok))
	lookupSpan.End()
	if !ok {
		return nil, nil
	}

	gapCtx, gapSpan := s.obs.Tracer.Start(ctx, "storage.keys.gapCheck")
	err := s.answerLocally(gapCtx, rpcOpKeys, sig, tid, eng, start, end)
	recordKeysError(gapSpan, err)
	gapSpan.End()
	if err != nil {
		return nil, err
	}

	return keyInfosFromEngine(eng.KeysContext(ctx, start, end)), nil
}
