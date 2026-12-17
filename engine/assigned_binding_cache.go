package engine

import (
	"bytes"
	"math"
	"slices"
	"sync/atomic"

	"github.com/maypok86/otter/v2"
	"github.com/maypok86/otter/v2/stats"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

const assignedBindingOverhead = 192

type assignedBindingKey struct {
	fingerprint signal.MetricSeriesID
	lineage     uint64
}

type assignedBinding struct {
	raw []byte
	id  signal.MetricSeriesID
}

type assignedBindingTable struct {
	entries  *otter.Cache[assignedBindingKey, assignedBinding]
	recent   []atomic.Uint64
	admitted atomic.Int64
	limit    int64
}

type assignedBindingCache struct {
	table  atomic.Pointer[assignedBindingTable]
	stats  *stats.Counter
	limit  int64
	hits   atomic.Int64
	misses atomic.Int64
}

func newAssignedBindingCache(limit int64) *assignedBindingCache {
	if limit <= assignedBindingOverhead {
		return nil
	}
	c := &assignedBindingCache{limit: limit, stats: stats.NewCounter()}
	// Keep recent misses within the same byte budget as the exact bindings.
	recent := make([]atomic.Uint64, limit/(64*8))
	table := &assignedBindingTable{recent: recent, limit: limit - int64(len(recent))*8}
	table.entries = otter.Must(&otter.Options[assignedBindingKey, assignedBinding]{
		MaximumWeight: uint64(table.limit),
		Weigher: func(_ assignedBindingKey, value assignedBinding) uint32 {
			return uint32(assignedBindingOverhead + len(value.raw))
		},
		StatsRecorder: c.stats,
	})
	c.table.Store(table)
	return c
}

func (c *assignedBindingCache) lookup(lineage uint64, fingerprint signal.MetricSeriesID, raw []byte) signal.MetricSeriesID {
	if c == nil || lineage == 0 {
		return 0
	}
	table := c.table.Load()
	if table == nil {
		return 0
	}
	entry, ok := table.entries.GetIfPresent(assignedBindingKey{fingerprint, lineage})
	if ok && bytes.Equal(entry.raw, raw) {
		c.hits.Add(1)
		return entry.id
	}
	c.misses.Add(1)
	return 0
}

func (c *assignedBindingCache) remember(lineage uint64, fingerprint, id signal.MetricSeriesID, raw []byte) {
	if c == nil || lineage == 0 || id == 0 {
		return
	}
	table := c.table.Load()
	weight := int64(len(raw)) + assignedBindingOverhead
	if table == nil || weight > min(table.limit, math.MaxUint32) {
		return
	}
	if table.admitted.Load() < table.limit {
		table.admitted.Add(weight)
	} else if len(table.recent) != 0 {
		// After the initial fill, a scan must revisit a miss before it owns any bytes.
		hash := diskCacheHash(signal.SeriesID{Lo: uint64(fingerprint), Hi: lineage})
		if table.recent[hash%uint64(len(table.recent))].Swap(hash) != hash {
			return
		}
	}
	table.entries.Set(assignedBindingKey{fingerprint, lineage}, assignedBinding{raw: slices.Clone(raw), id: id})
}

func (c *assignedBindingCache) sizeBytes() int64 {
	if c != nil {
		if table := c.table.Load(); table != nil {
			return table.sizeBytes()
		}
	}
	return 0
}

func (t *assignedBindingTable) sizeBytes() int64 {
	return int64(len(t.recent))*8 + int64(t.entries.WeightedSize())
}

func (c *assignedBindingCache) close() {
	if c != nil {
		// In-flight readers may finish with the old table without reattaching it.
		c.table.Store(nil)
	}
}

// AssignedBindingCacheStats reports exact hits and memory used by cached assigned bindings.
func (e *Engine) AssignedBindingCacheStats() (int64, backend.CacheStats, bool) {
	c := e.assignedBindings
	if c == nil {
		return 0, backend.CacheStats{}, false
	}
	table := c.table.Load()
	if table == nil {
		return 0, backend.CacheStats{}, false
	}
	table.entries.CleanUp()
	return c.limit, backend.CacheStats{
		Hits: c.hits.Load(), Misses: c.misses.Load(), Bytes: table.sizeBytes(),
		Items: table.entries.EstimatedSize(), Evictions: c.stats.Snapshot().Evictions,
	}, true
}
