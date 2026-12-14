package engine

import (
	"sync"
	"sync/atomic"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const (
	defaultSeriesCacheBytes = 512 << 20
	diskCacheWays           = 16
	diskCacheShards         = 256
)

type diskCacheEntry struct {
	id     signal.SeriesID
	newest int64
}

type diskCacheBucket struct {
	entries   [diskCacheWays]diskCacheEntry
	lineage   uint64
	published uint16 // One confirmed membership bit per way for lineage.
	used      uint8
	next      uint8
}

type diskCacheShard struct {
	mu      sync.Mutex
	buckets []diskCacheBucket
	count   int
}

type diskCacheCounters struct {
	hits, misses atomic.Int64
	evictions    atomic.Uint64
}

// diskSeriesCache shards synchronize historical lookup and retirement refresh.
// Numeric buckets retain no descriptors or registry references and need no GC scanning.
type diskSeriesCache struct {
	shards     []diskCacheShard
	maxBuckets int
	bytes      atomic.Int64
	counters   *[diskCacheShards]diskCacheCounters
}

func newDiskSeriesCache(budget int64) *diskSeriesCache {
	base := memsize.Of[diskSeriesCache]()
	shardBytes, bucketBytes := memsize.Of[diskCacheShard](), memsize.Of[diskCacheBucket]()
	if budget < base+shardBytes+bucketBytes {
		return nil
	}
	n := 1
	for n < diskCacheShards && int64(n*2)*(shardBytes+bucketBytes) <= budget-base {
		n *= 2
	}
	c := &diskSeriesCache{
		shards:     make([]diskCacheShard, n),
		maxBuckets: int((budget - base - int64(n)*shardBytes) / (int64(n) * bucketBytes)),
	}
	c.bytes.Store(base + memsize.Slice(c.shards))
	return c
}

func diskCacheHash(id signal.SeriesID) uint64 {
	h, _ := diskBloomHashes(id)
	return h
}

func diskCacheSecond(hash uint64, first, n int) int {
	second := int(mixDiskBloom(hash) % uint64(n))
	if second == first {
		second = (second + 1) % n
	}
	return second
}

func (b *diskCacheBucket) position(id signal.SeriesID) int {
	for i := range int(b.used) {
		if b.entries[i].id == id {
			return i
		}
	}
	return -1
}

func (c *diskSeriesCache) lookup(s *diskCacheShard, hash uint64, id signal.SeriesID) (*diskCacheBucket, int) {
	first := int((hash / uint64(len(c.shards))) % uint64(len(s.buckets)))
	b := &s.buckets[first]
	if pos := b.position(id); pos >= 0 {
		return b, pos
	}
	if len(s.buckets) == 1 {
		return nil, -1
	}
	b = &s.buckets[diskCacheSecond(hash, first, len(s.buckets))]
	pos := b.position(id)
	return b, pos
}

func (c *diskSeriesCache) get(id signal.SeriesID) (diskHeadEntry, bool) {
	if c == nil {
		return diskHeadEntry{}, false
	}
	h := diskCacheHash(id)
	i := h & uint64(len(c.shards)-1)
	s := &c.shards[i]
	s.mu.Lock()
	defer s.mu.Unlock()
	var b *diskCacheBucket
	pos := -1
	if len(s.buckets) != 0 {
		b, pos = c.lookup(s, h, id)
	}
	if pos < 0 {
		if c.counters != nil {
			c.counters[i].misses.Add(1)
		}
		return diskHeadEntry{}, false
	}
	if c.counters != nil {
		c.counters[i].hits.Add(1)
	}
	var proof uint64
	if b.published>>pos&1 != 0 {
		proof = b.lineage
	}
	return diskHeadEntry{newest: b.entries[pos].newest, descriptorLineage: proof, exists: true}, true
}

func (c *diskSeriesCache) put(id signal.SeriesID, newest int64) {
	c.remember(id, newest, 0)
}

func (c *diskSeriesCache) remember(id signal.SeriesID, newest int64, lineage uint64) {
	if c == nil {
		return
	}
	h := diskCacheHash(id)
	s := &c.shards[h&uint64(len(c.shards)-1)]
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.buckets) > 0 {
		if b, pos := c.lookup(s, h, id); pos >= 0 {
			entry := &b.entries[pos]
			entry.newest = max(entry.newest, newest)
			b.certify(pos, lineage)
			return
		}
	}
	if len(s.buckets) == 0 || (s.count >= len(s.buckets)*diskCacheWays*3/4 && len(s.buckets) < c.maxBuckets) {
		c.grow(s)
	}
	c.insert(s, diskCacheEntry{id: id, newest: newest}, lineage)
}

func (c *diskSeriesCache) insert(s *diskCacheShard, entry diskCacheEntry, lineage uint64) {
	hash := diskCacheHash(entry.id)
	first := int((hash / uint64(len(c.shards))) % uint64(len(s.buckets)))
	b, second := &s.buckets[first], &s.buckets[diskCacheSecond(hash, first, len(s.buckets))]
	if second.used < b.used {
		b = second
	}
	pos := b.next
	if b.used < diskCacheWays {
		pos = b.used
		b.used++
		s.count++
	} else {
		b.next = (b.next + 1) % diskCacheWays
		if c.counters != nil {
			c.counters[hash&uint64(len(c.shards)-1)].evictions.Add(1)
		}
	}
	b.entries[pos] = entry
	b.published &^= 1 << pos
	b.certify(int(pos), lineage)
}

// HistoricalSeriesCacheStats reports resident bytes and lifetime lookup and eviction counters.
func (e *Engine) HistoricalSeriesCacheStats() (int64, backend.CacheStats, bool) {
	e.mu.RLock()
	var cache *diskSeriesCache
	if e.head.disk != nil {
		cache = e.head.disk.cache
	}
	e.mu.RUnlock()
	if cache == nil || cache.counters == nil {
		return 0, backend.CacheStats{}, false
	}
	stats := backend.CacheStats{Bytes: cache.sizeBytes()}
	for i := range cache.shards {
		c := &cache.counters[i]
		stats.Hits += c.hits.Load()
		stats.Misses += c.misses.Load()
		stats.Evictions += c.evictions.Load()
	}
	return e.diskSeriesCacheBytes(), stats, true
}

func (b *diskCacheBucket) certify(pos int, lineage uint64) {
	if lineage == 0 || lineage < b.lineage {
		return
	}
	if lineage > b.lineage {
		b.lineage, b.published = lineage, 0
	}
	b.published |= 1 << pos
}

func (c *diskSeriesCache) grow(s *diskCacheShard) {
	old := s.buckets
	s.buckets = make([]diskCacheBucket, min(c.maxBuckets, max(1, len(old)*2)))
	c.bytes.Add(memsize.Slice(s.buckets) - memsize.Slice(old))
	s.count = 0
	for i := range old {
		for j := range int(old[i].used) {
			entry := old[i].entries[j]
			var proof uint64
			if old[i].published>>j&1 != 0 {
				proof = old[i].lineage
			}
			c.insert(s, entry, proof)
		}
	}
}

func (c *diskSeriesCache) clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		c.bytes.Add(-memsize.Slice(s.buckets))
		s.buckets, s.count = nil, 0
		s.mu.Unlock()
	}
}

func (c *diskSeriesCache) sizeBytes() int64 {
	if c == nil {
		return 0
	}
	return c.bytes.Load()
}

// takeEmptyBuckets transfers bucket capacity after all keys and proofs have expired.
func (c *diskSeriesCache) takeEmptyBuckets(old *diskSeriesCache) {
	if c == nil || old == nil || len(c.shards) != len(old.shards) || c.maxBuckets != old.maxBuckets {
		return
	}
	for i := range c.shards {
		prev, next := &old.shards[i], &c.shards[i]
		prev.mu.Lock()
		next.buckets, prev.buckets = prev.buckets, nil
		prev.count = 0
		bytes := memsize.Slice(next.buckets)
		old.bytes.Add(-bytes)
		prev.mu.Unlock()
		for j := range next.buckets {
			b := &next.buckets[j]
			b.used, b.next, b.lineage, b.published = 0, 0, 0, 0
		}
		c.bytes.Add(bytes)
	}
}
