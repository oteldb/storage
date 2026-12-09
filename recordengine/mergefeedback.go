package recordengine

import (
	"slices"
	"sync"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/mergeplan"
	"github.com/oteldb/storage/internal/timebucket"
)

type mergeProfile struct {
	memory, window int64
	granule, frame int
	algorithm      compress.Algorithm
	level          compress.Level
	streaming      bool
}

func (e *Engine) mergeProfile() mergeProfile {
	return mergeProfile{memory: e.mergeMemoryBudgetBytes(), window: e.mergeReadWindow,
		granule: e.mergeGranule, frame: e.mergeFrameBytes, algorithm: e.cfg.MergeCompression,
		level: e.cfg.MergeCompressionLevel, streaming: backend.StreamsWrites(e.cfg.Backend)}
}

type mergeRunKey struct {
	parts [maxTierParts]string
	n     int
}

func mergeKey(parts []*part) mergeRunKey {
	var key mergeRunKey
	key.n = len(parts)
	for i, p := range parts {
		key.parts[i] = p.prefix
	}
	slices.Sort(key.parts[:key.n])
	return key
}

type mergeObservation struct {
	profile     mergeProfile
	capBytes    int64
	outputs     int
	diskLimited bool
}

func (o mergeObservation) applies(profile mergeProfile, capBytes int64) bool {
	// Less memory cannot turn a known non-reducing run into a feasible merge.
	if profile.memory > o.profile.memory {
		return false
	}
	profile.memory = o.profile.memory
	return o.profile == profile && (!o.diskLimited || o.capBytes <= 0 || (capBytes > 0 && capBytes <= o.capBytes))
}

const (
	discardedMergeBytesLimit = mergeplan.DiscardedBytesLimit
	discardedMergeAttempts   = mergeplan.DiscardedAttempts
)

type mergeBucket struct{ level, start int64 }

func bucketForRun(parts []*part) mergeBucket {
	lo, hi := spanOf(parts)
	level, _ := timebucket.Finest(lo, hi)
	if level == 0 {
		level = timebucket.Top()
	}
	return mergeBucket{level, timebucket.Of(lo, level)}
}

type mergeBucketFeedback struct {
	shape         mergeObservation
	bytes         int64
	attempts      int
	rowsPerOutput int64
	parked        map[string]struct{}
}

type mergeFeedback struct {
	mu      sync.RWMutex
	runs    map[mergeRunKey]mergeObservation
	buckets map[mergeBucket]*mergeBucketFeedback
}

func (f *mergeFeedback) empty() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.runs) == 0 && len(f.buckets) == 0
}

func (f *mergeFeedback) backedOff(profile mergeProfile, capBytes int64) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for _, b := range f.buckets {
		if len(b.parked) > 0 && b.shape.applies(profile, capBytes) {
			return true
		}
	}
	return false
}

func (f *mergeFeedback) expected(parts []*part, profile mergeProfile, capBytes int64) int {
	return f.plan(parts, profile, capBytes, false)
}

func (f *mergeFeedback) plan(parts []*part, profile mergeProfile, capBytes int64, background bool) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if o, ok := f.runs[mergeKey(parts)]; ok && o.applies(profile, capBytes) {
		return o.outputs
	}
	b := f.buckets[bucketForRun(parts)]
	if !background || b == nil || !b.shape.applies(profile, capBytes) {
		return 1
	}
	if len(b.parked) > 0 {
		var old, fresh int64
		for _, p := range parts {
			if _, ok := b.parked[p.prefix]; ok {
				old += p.sizeBytes()
			} else {
				fresh += p.sizeBytes()
			}
		}
		if fresh < old {
			return len(parts)
		}
	}
	if b.rowsPerOutput > 0 {
		// Similar candidates can still compress differently. Bias ranking toward runs
		// that fit the observed output capacity, while allowing a smaller run to probe.
		rows := max(partRows(parts), 1)
		return int(min(1+(rows-1)/b.rowsPerOutput, int64(len(parts)-1)))
	}
	return 1
}

// observe parks the current bucket inventory when its speculative rewrite budget runs out.
// Subsequent rejected runs add only their own inputs to the parked set.
func (f *mergeFeedback) observe(
	live, selected []*part, profile mergeProfile, capBytes int64, outputs int, diskLimited bool, bytes, rowsPerOutput int64,
) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	o := mergeObservation{profile: profile, capBytes: capBytes, outputs: outputs, diskLimited: diskLimited}
	if f.runs == nil {
		f.runs = make(map[mergeRunKey]mergeObservation)
	}
	f.runs[mergeKey(selected)] = o
	if f.buckets == nil {
		f.buckets = make(map[mergeBucket]*mergeBucketFeedback)
	}
	key := bucketForRun(selected)
	b := f.buckets[key]
	if b == nil || !b.shape.applies(profile, capBytes) {
		b = &mergeBucketFeedback{shape: o}
		f.buckets[key] = b
	}
	b.shape.diskLimited = b.shape.diskLimited || diskLimited
	b.attempts++
	b.bytes += bytes
	if rowsPerOutput > 0 {
		b.rowsPerOutput = rowsPerOutput
	}

	if len(b.parked) > 0 {
		for _, p := range selected {
			b.parked[p.prefix] = struct{}{}
		}
		return false
	}
	if !mergeplan.SpeculationExhausted(b.attempts, b.bytes) {
		return false
	}
	b.parked = make(map[string]struct{})
	for _, p := range live {
		if timebucket.Of(p.minTime, key.level) == key.start && timebucket.Of(p.maxTime, key.level) == key.start {
			b.parked[p.prefix] = struct{}{}
		}
	}
	return true
}

// Only mutations prune their current part set; an inspection snapshot may already be stale.
func (f *mergeFeedback) prune(parts []*part) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.runs) == 0 && len(f.buckets) == 0 {
		return
	}
	live := make(map[string]struct{}, len(parts))
	active := make(map[mergeBucket]struct{})
	for _, p := range parts {
		live[p.prefix] = struct{}{}
		for _, level := range mergeLadder {
			if timebucket.Fits(p.minTime, p.maxTime, level) {
				active[mergeBucket{level, timebucket.Of(p.minTime, level)}] = struct{}{}
			}
		}
	}
	for key := range f.runs {
		for _, id := range key.parts[:key.n] {
			if _, ok := live[id]; !ok {
				delete(f.runs, key)
				break
			}
		}
	}
	for key, b := range f.buckets {
		if _, ok := active[key]; !ok {
			delete(f.buckets, key)
			continue
		}
		for id := range b.parked {
			if _, ok := live[id]; !ok {
				delete(b.parked, id)
			}
		}
		if b.parked != nil && len(b.parked) == 0 {
			delete(f.buckets, key)
		}
	}
}

func mergeSized(parts []*part) bool {
	for _, p := range parts {
		columns := p.reader.Manifest().Columns
		for i := range columns {
			if !columns[i].Const && !columns[i].HasSizing {
				return false
			}
		}
	}
	return true
}

func (e *Engine) usefulMerge(src, out []*part) bool {
	if len(out) < len(src) || partRows(out) < partRows(src) {
		return true
	}
	if timebucket.SplitsFrom(src, partSpan, minInt64) {
		return true
	}
	if len(out) <= len(src) && !mergeSized(src) && mergeSized(out) {
		return true
	}
	pending := false
	for _, p := range src {
		pending = pending || e.compressionForces(p)
	}
	if !pending {
		return false
	}
	return !slices.ContainsFunc(out, e.compressionForces)
}
