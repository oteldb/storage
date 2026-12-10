package block

import (
	"context"
	"math"
	"sync/atomic"

	"github.com/go-faster/errors"
	"github.com/maypok86/otter/v2"
	"github.com/maypok86/otter/v2/stats"

	"github.com/oteldb/storage/backend"
)

// ScanCache holds immutable directories and decompressed frames for ranged queries.
type ScanCache struct {
	entries *otter.Cache[scanCacheKey, scanCacheEntry]
	next    atomic.Uint64
}

type scanCacheKey struct {
	reader uint64
	column int
	frame  int // -1 identifies the column directory.
}

type scanCacheEntry struct {
	prototype *Decoder
	frame     []byte
}

// NewScanCache returns a byte-bounded cache, or nil when disabled.
func NewScanCache(bytes int64) *ScanCache {
	if bytes <= 0 {
		return nil
	}
	return &ScanCache{entries: otter.Must(&otter.Options[scanCacheKey, scanCacheEntry]{
		MaximumWeight: uint64(min(bytes, math.MaxUint32-1)),
		Weigher: func(_ scanCacheKey, e scanCacheEntry) uint32 {
			size := int64(cap(e.frame))
			if e.prototype != nil {
				size = e.prototype.MetadataBytes()
			}
			return uint32(min(size+256, math.MaxUint32))
		},
		StatsRecorder: stats.NewCounter(),
	})}
}

// Stats reports cache lookups, automatic evictions and weighted occupancy.
func (c *ScanCache) Stats() backend.CacheStats {
	if c == nil {
		return backend.CacheStats{}
	}
	c.entries.CleanUp()
	s := c.entries.Stats()
	return backend.CacheStats{
		Hits: int64(s.Hits), Misses: int64(s.Misses), Evictions: s.Evictions,
		Bytes: int64(c.entries.WeightedSize()), Items: c.entries.EstimatedSize(),
	}
}

// WithScanCache shares a cache across part readers. Reopened parts get fresh cache keys.
func WithScanCache(c *ScanCache) ReadOption {
	return func(r *PartReader) {
		if c != nil {
			r.scanCache, r.scanReaderID = c, c.next.Add(1)
		}
	}
}

func (r *PartReader) cachedDecoder(ctx context.Context, name string, column int) (*Decoder, error) {
	key := scanCacheKey{reader: r.scanReaderID, column: column, frame: -1}
	entry, err := r.scanCache.entries.Get(ctx, key, otter.LoaderFunc[scanCacheKey, scanCacheEntry](
		func(ctx context.Context, _ scanCacheKey) (scanCacheEntry, error) {
			d, err := r.loadDecoder(ctx, name, column, 0)
			if err != nil {
				return scanCacheEntry{}, err
			}
			if src := d.streams.dir.src; src != nil {
				src.ctx = context.Background()
				src.timing = nil
			}
			return scanCacheEntry{prototype: d}, nil
		}))
	if err != nil {
		return nil, err
	}
	d := entry.prototype.Clone(ctx)
	if src := d.streams.dir.src; src != nil {
		src.cache, src.cacheKey = r.scanCache, key
	}
	return d, nil
}

func (s *blockStreams) cachedFrame(src *frameSource, frame int) ([]byte, error) {
	key := src.cacheKey
	key.frame = frame
	entry, err := src.cache.entries.Get(src.ctx, key, otter.LoaderFunc[scanCacheKey, scanCacheEntry](
		func(_ context.Context, _ scanCacheKey) (scanCacheEntry, error) {
			raw, err := s.dir.frame(frame)
			if err != nil {
				return scanCacheEntry{}, errors.Wrapf(err, "frame %d", frame)
			}
			data, err := s.dir.decompress(s.comp, nil, frame, raw, true)
			return scanCacheEntry{frame: data}, err
		}))
	return entry.frame, err
}
