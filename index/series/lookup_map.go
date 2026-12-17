package series

import (
	"math/bits"
	"sync"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

// LookupMap stores exact canonical descriptors and integer values under caller-supplied keys.
type LookupMap[V ~uint32 | ~uint64] struct {
	shards      []lookupShard[V]
	templates   *AttributeTemplates
	recentSlots int
	bankLimit   int64
	baseBytes   int64
}

type lookupShard[V ~uint32 | ~uint64] struct {
	mu        sync.RWMutex
	active    lookupBank[V]
	previous  lookupBank[V]
	recent    []signal.SeriesID
	evictions uint64
	filled    bool
}

type lookupBank[V ~uint32 | ~uint64] struct {
	index  *Index
	values []V
	bytes  int64
}

// LookupMapStats reports charged bytes and the number of entries evicted in bank rotations.
type LookupMapStats struct {
	Bytes     int64
	Items     int
	Evictions uint64
}

// NewLookupMap creates a sharded map within budget, including its template and admission tables.
func NewLookupMap[V ~uint32 | ~uint64](budget int64, variableKeys ...[]byte) *LookupMap[V] {
	if budget < 16<<10 {
		return nil
	}
	// Keep descriptors that share resources and values in the same interners.
	n := int(min(max(budget/(64<<20), 1), 4))
	recent := min(budget/(128*int64(n)), 65536/int64(n))
	poolBytes := min(budget/8, 8<<20)
	shards := make([]lookupShard[V], n)
	base := memsize.Of[LookupMap[V]]() + memsize.Slice(shards)
	admissionBytes := int64(n) * recent * memsize.Of[signal.SeriesID]()
	templates := NewAttributeTemplates(poolBytes, variableKeys...)
	if templates == nil {
		poolBytes = 0
	}
	return &LookupMap[V]{
		shards: shards, templates: templates, recentSlots: int(recent), baseBytes: base,
		bankLimit: (budget - base - poolBytes - admissionBytes) / int64(2*n),
	}
}

func lookupHash(id signal.SeriesID) uint64 {
	x := id.Lo ^ bits.RotateLeft64(id.Hi, 29)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (b *lookupBank[V]) find(key signal.SeriesID, raw []byte) (uint32, bool, bool) {
	if b.index != nil {
		if ref, ok := b.index.Ref(key); ok {
			return ref, b.index.View().EqualCanonical(int(ref), raw), true
		}
	}
	return 0, false, false
}

// Get returns the value only if both the key and canonical descriptor match.
func (m *LookupMap[V]) Get(key signal.SeriesID, raw []byte) (value V, ok bool) {
	s := &m.shards[lookupHash(key)%uint64(len(m.shards))]
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ref, equal, _ := s.active.find(key, raw); equal {
		return s.active.values[ref], true
	}
	if ref, equal, _ := s.previous.find(key, raw); equal {
		return s.previous.values[ref], true
	}
	return value, false
}

func (s *lookupShard[V]) rotate() {
	s.evictions += uint64(len(s.previous.values))
	s.previous, s.active = s.active, lookupBank[V]{}
}

// Put remembers a value for a canonical descriptor. Distinct descriptors with the same key
// may miss. Once a shard fills, a miss needs a second observation before it can evict a bank.
func (m *LookupMap[V]) Put(key signal.SeriesID, raw []byte, value V) bool {
	// Leave room for interned values and for slice growth before rotating.
	reserve := buildbudget.Add(2048, buildbudget.Mul(8, int64(len(raw))))
	if reserve >= m.bankLimit {
		return false
	}
	hash := lookupHash(key)
	s := &m.shards[hash%uint64(len(m.shards))]
	s.mu.Lock()
	defer s.mu.Unlock()
	if ref, equal, exists := s.active.find(key, raw); exists {
		if equal {
			s.active.values[ref] = value
		}
		return equal
	}
	if ref, equal, _ := s.previous.find(key, raw); equal {
		s.previous.values[ref] = value
		return true
	}
	rotate := s.active.bytes+max(reserve, s.active.bytes/4) > m.bankLimit
	if rotate && s.previous.index != nil && !s.filled {
		s.filled = true
		s.recent = make([]signal.SeriesID, m.recentSlots)
	}
	if s.filled && len(s.recent) > 0 {
		slot := &s.recent[(hash>>32)%uint64(len(s.recent))]
		if *slot != key {
			*slot = key
			return false
		}
	}

	var descriptor signal.Series
	n, err := signal.DecodeSeriesInto(&descriptor, raw)
	if err != nil || n != len(raw) {
		return false
	}
	if rotate {
		s.rotate()
	}
	b := &s.active
	if b.index == nil {
		b.index = NewWithAttributeTemplates(nil, m.templates)
	}
	b.index.addWithKey(key, descriptor)
	b.values = append(b.values, value)
	b.bytes = b.index.SizeBytes() + memsize.Of[Index]() + memsize.Slice(b.values)
	if b.bytes > m.bankLimit {
		s.evictions += uint64(len(b.values))
		s.active = lookupBank[V]{}
		return false
	}
	return true
}

// Stats reports the charged state, including both banks and their shared templates.
func (m *LookupMap[V]) Stats() LookupMapStats {
	out := LookupMapStats{Bytes: m.baseBytes + m.templates.SizeBytes()}
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		out.Bytes += s.active.bytes + s.previous.bytes + memsize.Slice(s.recent)
		out.Items += len(s.active.values) + len(s.previous.values)
		out.Evictions += s.evictions
		s.mu.RUnlock()
	}
	return out
}
