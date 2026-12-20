package storage

import (
	"context"
	"math"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

type tenantSignal struct {
	tenant signal.TenantID
	signal signal.Signal
}

type tenantPartShape struct {
	total, sealed, backlog, candidates, bytes int64
	stale                                     bool
}

type tenantHeadShape struct {
	items, bytes, identity, walBytes, walSegments int64
}

type healthMetrics struct {
	registration otelmetric.Registration
	parts        atomic.Pointer[map[tenantSignal]tenantPartShape]
}

func (s *Storage) registerHealthMetrics() error {
	mp := s.opts.MeterProvider
	if mp == nil {
		return nil
	}
	meter := mp.Meter("github.com/oteldb/storage")
	var err error
	gauge := func(name, description, unit string) otelmetric.Int64ObservableGauge {
		if err != nil {
			return nil
		}
		var g otelmetric.Int64ObservableGauge
		g, err = meter.Int64ObservableGauge(name, otelmetric.WithDescription(description), otelmetric.WithUnit(unit))
		return g
	}
	counter := func(name, description, unit string) otelmetric.Int64ObservableCounter {
		if err != nil {
			return nil
		}
		var c otelmetric.Int64ObservableCounter
		c, err = meter.Int64ObservableCounter(name, otelmetric.WithDescription(description), otelmetric.WithUnit(unit))
		return c
	}
	pool := gauge("storage.memory.pool.bytes", "Process memory pool limits and current reservations", "By")
	mergeSlots := gauge("storage.merge.concurrency.limit", "Maximum background merge slots on this node", "{job}")
	cacheSize := gauge("storage.cache.bytes", "Resident bytes and configured capacity of enabled caches", "By")
	cacheRequests := counter("storage.cache.requests", "Lookups in enabled storage caches by result", "{lookup}")
	cacheEvictions := counter("storage.cache.evictions", "Automatic evictions from enabled storage caches", "{entry}")
	decodeEvictions := counter("storage.metric.decode.cache.evictions", "Metric decode cache evictions by entry kind", "{entry}")
	parts := gauge("storage.tenant.engine.parts", "Local tenant parts by state from the last maintenance pass", "{part}")
	storeBytes := gauge("storage.tenant.engine.bytes", "Tenant bytes held in parts, the head, identities or the WAL", "By")
	headItems := gauge("storage.tenant.head.items", "Tenant items held in active and frozen heads", "{item}")
	walSegments := gauge("storage.tenant.wal.segments", "Tenant WAL segments still on disk", "{segment}")
	admission := counter("storage.tenant.ingest.items", "Cumulative tenant admission outcomes across all signals", "{item}")
	if err != nil {
		return err
	}

	h := &healthMetrics{}
	h.registration, err = meter.RegisterCallback(func(_ context.Context, o otelmetric.Observer) error {
		observePool := func(name string, capacity, used int64) {
			if capacity <= 0 {
				return
			}
			label := attribute.String("pool", name)
			o.ObserveInt64(pool, capacity, otelmetric.WithAttributes(label, attribute.String("state", "limit")))
			o.ObserveInt64(pool, used, otelmetric.WithAttributes(label, attribute.String("state", "used")))
		}
		state := s.buildPool.State()
		observePool("build", state.LimitBytes, state.UsedBytes)
		state = s.mergePool.State()
		observePool("merge", state.LimitBytes, state.UsedBytes)
		state = s.decodeBudget.State()
		observePool("metric_decode", state.LimitBytes, state.UsedBytes)
		recordLimit, recordHeld := s.recordReadAdmission.Usage()
		observePool("record_read", recordLimit, recordHeld)
		if s.maxQueryBytes > 0 {
			o.ObserveInt64(pool, s.maxQueryBytes, otelmetric.WithAttributes(
				attribute.String("pool", "query_default"), attribute.String("state", "limit")))
		}
		o.ObserveInt64(mergeSlots, int64(s.mergeFanoutLimit()))

		s.observeCacheHealth(o, cacheSize, cacheRequests, cacheEvictions, decodeEvictions)

		if snapshot := h.parts.Load(); snapshot != nil {
			for key, shape := range *snapshot {
				tenant, sig := attribute.String("tenant", string(key.tenant)), attribute.String("signal", key.signal.String())
				o.ObserveInt64(parts, shape.total, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "total")))
				o.ObserveInt64(parts, shape.sealed, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "sealed")))
				o.ObserveInt64(parts, shape.backlog, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "backlog")))
				if !shape.stale {
					o.ObserveInt64(parts, shape.candidates, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "candidates")))
				}
				o.ObserveInt64(storeBytes, shape.bytes, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "parts")))
			}
		}
		tenants := make(map[signal.TenantID]struct{})
		for key, head := range s.tenantHeads() {
			tenants[key.tenant] = struct{}{}
			tenant, sig := attribute.String("tenant", string(key.tenant)), attribute.String("signal", key.signal.String())
			o.ObserveInt64(headItems, head.items, otelmetric.WithAttributes(tenant, sig))
			o.ObserveInt64(walSegments, head.walSegments, otelmetric.WithAttributes(tenant, sig))
			o.ObserveInt64(storeBytes, head.bytes, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "head")))
			o.ObserveInt64(storeBytes, head.identity, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "identity")))
			o.ObserveInt64(storeBytes, head.walBytes, otelmetric.WithAttributes(tenant, sig, attribute.String("state", "wal")))
		}
		for tid := range tenants {
			a := s.AdmissionStats(tid)
			tenant := attribute.String("tenant", string(tid))
			o.ObserveInt64(admission, a.Accepted, otelmetric.WithAttributes(tenant, attribute.String("outcome", "accepted")))
			o.ObserveInt64(admission, a.Rejected(), otelmetric.WithAttributes(tenant, attribute.String("outcome", "rejected")))
			o.ObserveInt64(admission, a.SampledDropped, otelmetric.WithAttributes(tenant, attribute.String("outcome", "sampled_dropped")))
		}
		return nil
	}, pool, mergeSlots, cacheSize, cacheRequests, cacheEvictions, decodeEvictions, parts, storeBytes, headItems, walSegments, admission)
	if err == nil {
		s.healthMetrics = h
	}
	return err
}

func (s *Storage) observeCacheHealth(o otelmetric.Observer, cacheSize otelmetric.Int64ObservableGauge,
	cacheRequests, cacheEvictions, decodeEvictions otelmetric.Int64ObservableCounter,
) {
	observeCache := func(name, scope string, capacity int64, stats backend.CacheStats, labels ...attribute.KeyValue) {
		labels = append(labels, attribute.String("cache", name), attribute.String("cache_scope", scope))
		opts := otelmetric.WithAttributes(labels...)
		o.ObserveInt64(cacheSize, capacity, opts, otelmetric.WithAttributes(attribute.String("state", "capacity")))
		o.ObserveInt64(cacheSize, stats.Bytes, opts, otelmetric.WithAttributes(attribute.String("state", "resident")))
		o.ObserveInt64(cacheRequests, stats.Hits, opts, otelmetric.WithAttributes(attribute.String("result", "hit")))
		o.ObserveInt64(cacheRequests, stats.Misses, opts, otelmetric.WithAttributes(attribute.String("result", "miss")))
		o.ObserveInt64(cacheEvictions, int64(min(stats.Evictions, math.MaxInt64)), opts)
	}
	if c, ok := s.backend.(interface{ Stats() backend.CacheStats }); ok {
		observeCache("object", "node", s.opts.ReadCacheBytes, c.Stats())
	}
	if c := s.recordDecodeCache; c != nil {
		observeCache("record_decode", "node", s.opts.RecordDecodeCacheBytes, c.Stats())
	}

	for tid, eng := range s.engineSnapshotByTenant() {
		tenantLabel := attribute.String("tenant", string(tenantOfShard(tid)))
		shardLabel := attribute.String("shard", string(tid))
		if d, ok := eng.DecodeCacheStats(); ok {
			observeCache("metric_decode", "tenant", s.opts.DecodeCacheBytes,
				backend.CacheStats{Hits: d.Hits, Misses: d.Misses, Evictions: d.Evictions, Bytes: d.Bytes},
				tenantLabel, shardLabel)
			const marksEntry = "marks"
			for _, entry := range [...]struct {
				kind    string
				evicted uint64
			}{{"sample", d.SampleEvictions}, {"directory", d.DirectoryEvictions}, {marksEntry, d.MarkEvictions}} {
				o.ObserveInt64(decodeEvictions, int64(min(entry.evicted, math.MaxInt64)), otelmetric.WithAttributes(
					tenantLabel, shardLabel, attribute.String("entry", entry.kind)))
			}
		}
		if capacity, stats, ok := eng.HistoricalSeriesCacheStats(); ok {
			observeCache("metric_series_history", "tenant", capacity, stats, tenantLabel, shardLabel)
		}
		if capacity, stats, ok := eng.AssignedBindingCacheStats(); ok {
			observeCache("metric_assigned_binding", "tenant", capacity, stats, tenantLabel, shardLabel)
		}
	}
}

func addTenantParts(
	dst map[tenantSignal]tenantPartShape, key tenantSignal, parts, sealed, backlog, candidates int, bytes int64, stale bool,
) {
	if dst == nil {
		return
	}
	t := dst[key]
	t.total += int64(parts)
	t.sealed += int64(sealed)
	t.backlog += int64(backlog)
	t.candidates += int64(candidates)
	t.bytes += bytes
	t.stale = t.stale || stale
	dst[key] = t
}

// tenantHeads folds local shards by their public tenant ID without reopening parts or WAL files.
func (s *Storage) tenantHeads() map[tenantSignal]tenantHeadShape {
	heads := make(map[tenantSignal]tenantHeadShape)
	add := func(tid signal.TenantID, sig signal.Signal, items, headBytes, identity int64, segments int, walBytes int64) {
		key := tenantSignal{tenant: tenantOfShard(tid), signal: sig}
		h := heads[key]
		h.items += items
		h.bytes += headBytes
		h.identity += identity
		h.walBytes += walBytes
		h.walSegments += int64(segments)
		heads[key] = h
	}
	for tid, eng := range s.engineSnapshotByTenant() {
		h := eng.Stats()
		segments, bytes, _, _ := eng.WALState()
		add(tid, signal.Metric, h.HeadSamples, h.HeadBytes, h.IdentityBytes, segments, bytes)
	}
	for _, sig := range recordSignals {
		for tid, eng := range s.recordEngineSnapshot(sig) {
			h := eng.Stats()
			segments, bytes, _, _ := eng.WALState()
			add(tid, sig, h.HeadRecords, h.HeadBytes, h.IdentityBytes, segments, bytes)
		}
	}
	return heads
}
