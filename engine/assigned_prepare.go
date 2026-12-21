package engine

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/oteldb/storage/signal"
)

const (
	maxAssignedPrepareBatches = 8
	minAssignedPreparePoints  = 64
	maxAssignedPrepareProbes  = 8192
	maxAssignedPrepareBytes   = 2 << 20
	assignedPrepareReserve    = 4 << 20
	assignedPrepareWindow     = 64
)

type assignedLookupQueue struct {
	inFlight atomic.Int32
	mu       sync.Mutex
	pending  []*assignedPreparation
	running  bool
}

type assignedPreparation struct {
	snapshot *seriesSnapshot
	raw      []byte
	probes   []assignedProbe
	done     chan struct{}
}

type assignedProbe struct {
	point, start, end int
	fingerprint       signal.MetricSeriesID
	id                signal.MetricSeriesID
	occupied          bool
	recoverable       bool
	err               error
}

func (e *Engine) prepareAssignedLookup(ctx context.Context, points int,
	descriptor func([]byte, int) []byte, runs []MetricSeriesRun,
) *assignedPreparation {
	if descriptor == nil || points < minAssignedPreparePoints || !e.standaloneAssignedHeads() ||
		points > maxAssignedPrepareProbes && len(runs) == 0 {
		return nil
	}
	// The estimate includes descriptor bytes, probe records and the sorted group.
	slots := min(maxAssignedPrepareBatches, e.residentHeadTarget()/16/assignedPrepareReserve)
	if slots <= 0 {
		return nil
	}
	e.mu.RLock()
	snapshot := e.seriesTable
	if snapshot == nil || len(snapshot.roots) == 0 || !e.assignedLookups.reserve(int32(slots)) {
		e.mu.RUnlock()
		return nil
	}
	snapshot.acquire()
	e.mu.RUnlock()

	p := &assignedPreparation{snapshot: snapshot}
	if !e.collectAssignedProbes(p, points, descriptor, runs) || len(p.probes) == 0 {
		p.release(&e.assignedLookups)
		return nil
	}

	p.done = make(chan struct{})
	e.assignedLookups.submit(ctx, e.assignedBindings, p)
	return p
}

func (e *Engine) collectAssignedProbes(p *assignedPreparation, points int,
	descriptor func([]byte, int) []byte, runs []MetricSeriesRun,
) bool {
	var window [assignedPrepareWindow]assignedProbe
	var packed []byte
	var scanned int
	for i := 0; i < points; {
		packed = packed[:0]
		n := 0
		for i < points && n < len(window) && len(packed) < 64<<10 {
			raw := descriptor(packed[len(packed):], i)
			if scanned == maxAssignedPrepareProbes || len(raw) > maxAssignedPrepareBytes {
				return false
			}
			window[n] = assignedProbe{
				point: i, start: len(packed), end: len(packed) + len(raw),
				fingerprint: signal.MetricFingerprint(raw),
			}
			packed = append(packed, raw...)
			n++
			scanned++
			if len(runs) != 0 && runs[0].Start == i {
				i, runs = runs[0].End, runs[1:]
			} else {
				i++
			}
		}

		// Head membership only filters preparation. The writer still checks the exact
		// descriptor, including collisions, against the head and catalog it sees.
		resident := e.residentAssignedProbes(window[:n])
		for i, probe := range window[:n] {
			if resident&(uint64(1)<<i) != 0 {
				continue
			}
			raw := packed[probe.start:probe.end]
			if len(raw) > maxAssignedPrepareBytes-len(p.raw) {
				return false
			}
			probe.start, probe.end = len(p.raw), len(p.raw)+len(raw)
			p.raw = append(p.raw, raw...)
			p.probes = append(p.probes, probe)
		}
	}
	return true
}

func (e *Engine) residentAssignedProbes(probes []assignedProbe) uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var resident uint64
	for i, probe := range probes {
		id := assignedKey(probe.fingerprint)
		for h := e.head; h != nil; h = h.frozen {
			if h.series.Has(id) {
				resident |= uint64(1) << i
				break
			}
		}
	}
	return resident
}

func (p *assignedPreparation) release(q *assignedLookupQueue) {
	p.snapshot.release()
	q.inFlight.Add(-1)
}

func (q *assignedLookupQueue) reserve(limit int32) bool {
	for used := q.inFlight.Load(); used < limit; used = q.inFlight.Load() {
		if q.inFlight.CompareAndSwap(used, used+1) {
			return true
		}
	}
	return false
}

// Only requests ready at dispatch share dictionary cursors. There is no batching timer.
func (q *assignedLookupQueue) submit(ctx context.Context, cache *assignedBindingCache, p *assignedPreparation) {
	q.mu.Lock()
	q.pending = append(q.pending, p)
	if !q.running {
		q.running = true
		go q.drain(ctx, cache)
	}
	q.mu.Unlock()
	<-p.done
}

func (q *assignedLookupQueue) drain(ctx context.Context, cache *assignedBindingCache) {
	var group [maxAssignedPrepareBatches]*assignedPreparation
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		snapshot := q.pending[0].snapshot
		n := 1
		for n < len(q.pending) && q.pending[n].snapshot == snapshot {
			n++
		}
		copy(group[:n], q.pending[:n])
		q.pending = slices.Delete(q.pending, 0, n)
		q.mu.Unlock()

		probeAssignedGroup(ctx, snapshot, cache, group[:n])
		for _, p := range group[:n] {
			close(p.done)
		}
		clear(group[:n])
	}
}

func probeAssignedGroup(ctx context.Context, snapshot *seriesSnapshot, cache *assignedBindingCache, group []*assignedPreparation) {
	type candidate struct {
		probe *assignedProbe
		raw   []byte
	}
	lineage := snapshot.membershipLineage()
	var candidates []candidate
	for _, p := range group {
		for i := range p.probes {
			probe := &p.probes[i]
			raw := p.raw[probe.start:probe.end]
			if id := cache.lookup(lineage, probe.fingerprint, raw); id != 0 {
				probe.id, probe.occupied, probe.recoverable = id, true, true
				continue
			}
			candidates = append(candidates, candidate{probe, raw})
		}
	}
	if len(candidates) == 0 {
		return
	}
	slices.SortFunc(candidates, func(a, b candidate) int {
		return cmp.Compare(a.probe.fingerprint, b.probe.fingerprint)
	})
	for _, root := range snapshot.roots {
		reader := root.run.MetricReader(ctx)
		collisions := root.run.CollisionHighWater() != 0
		for _, item := range candidates {
			p := item.probe
			if p.err != nil || p.id != 0 || !collisions && !root.run.MayContainID(assignedKey(p.fingerprint)) {
				continue
			}
			id, taken, err := reader.Probe(p.fingerprint, item.raw)
			p.id, p.occupied, p.err = id, p.occupied || taken, err
			if err == nil && id != 0 && root.published.Load() {
				p.recoverable = true
				cache.remember(lineage, p.fingerprint, id, item.raw)
			}
		}
	}
}
