package engine

import (
	"sync/atomic"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
)

type assignedBindingCache struct {
	entries atomic.Pointer[series.LookupMap[signal.MetricSeriesID]]
	limit   int64
	hits    atomic.Int64
	misses  atomic.Int64
}

const maxAssignedBindingCacheBytes = 1 << 30

func assignedBindingCacheBudget(seriesBytes, processBytes int64) int64 {
	if seriesBytes <= 0 {
		return 0
	}
	limit := 2 * min(seriesBytes, maxAssignedBindingCacheBytes/2)
	if processBytes > 0 {
		limit = min(limit, processBytes/8)
	}
	return limit
}

func newAssignedBindingCache(limit int64) *assignedBindingCache {
	entries := newCompactBindingMap[signal.MetricSeriesID](limit)
	if entries == nil {
		return nil
	}
	c := &assignedBindingCache{limit: limit}
	c.entries.Store(entries)
	return c
}

func newCompactBindingMap[V ~uint64](limit int64) *series.LookupMap[V] {
	return series.NewLookupMap[V](limit,
		[]byte("instance"), []byte("cpu"), []byte("mode"), []byte("device"),
		[]byte("mountpoint"), []byte("quantile"), []byte("le"))
}

func (c *assignedBindingCache) lookup(lineage uint64, fingerprint signal.MetricSeriesID, raw []byte) signal.MetricSeriesID {
	if c == nil || lineage == 0 {
		return 0
	}
	entries := c.entries.Load()
	if entries == nil {
		return 0
	}
	id, ok := entries.Get(signal.SeriesID{Hi: lineage, Lo: uint64(fingerprint)}, raw)
	if ok {
		c.hits.Add(1)
		return id
	}
	c.misses.Add(1)
	return 0
}

// Only bindings verified against a published root may enter this cache.
func (c *assignedBindingCache) remember(lineage uint64, fingerprint, id signal.MetricSeriesID, raw []byte) {
	if c == nil || lineage == 0 || id == 0 {
		return
	}
	if entries := c.entries.Load(); entries != nil {
		entries.Put(signal.SeriesID{Hi: lineage, Lo: uint64(fingerprint)}, raw, id)
	}
}

func (c *assignedBindingCache) sizeBytes() int64 {
	if c != nil {
		if entries := c.entries.Load(); entries != nil {
			return entries.Stats().Bytes
		}
	}
	return 0
}

func (c *assignedBindingCache) close() {
	if c != nil {
		// In-flight readers may finish with the old table without reattaching it.
		c.entries.Store(nil)
	}
}

// AssignedBindingCacheStats reports exact hits and memory used by cached assigned bindings.
func (e *Engine) AssignedBindingCacheStats() (int64, backend.CacheStats, bool) {
	c := e.assignedBindings
	if c == nil {
		return 0, backend.CacheStats{}, false
	}
	entries := c.entries.Load()
	if entries == nil {
		return 0, backend.CacheStats{}, false
	}
	bound := entries.Stats()
	return c.limit, backend.CacheStats{
		Hits: c.hits.Load(), Misses: c.misses.Load(), Bytes: bound.Bytes,
		Items: bound.Items, Evictions: bound.Evictions,
	}, true
}
