package storage

import (
	"maps"
	"sync"

	"github.com/oteldb/storage/signal"
)

// sizeRetentionCache memoizes per-signal cutoffs against each tenant's part set and budgets.
// Recomputing them reuses the byte counts on unchanged part readers.
//
// The memoization is exact rather than a heuristic: parts are immutable and the cutoffs are a pure
// function of their time bounds, byte sizes, and the budgets. The one thing that can move a part's
// byte size under a stable part set is erasure coding (full copies → shards), which forgets the
// tenant's entry as it converts — see [Storage.convertColdParts].
//
// One entry covers the tenant's budgeted signals, including their shared cutoff when configured.
type sizeRetentionCache struct {
	mu           sync.Mutex
	byTenant     map[signal.TenantID]sizeRetentionEntry
	revisions    map[signal.TenantID]uint64
	nextRevision uint64
}

// sizeRetentionEntry is one tenant's memoized per-signal cutoffs and the part-set fingerprint they
// belong to.
type sizeRetentionEntry struct {
	parts    uint64
	decision sizeRetentionDecision
}

// lookup returns the cutoffs memoized for the given part-set fingerprint, if they are still current.
func (c *sizeRetentionCache) lookup(t signal.TenantID, parts uint64) (bySignal, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.byTenant[t]
	if !ok || e.parts != parts {
		return bySignal{}, false
	}

	return e.decision.cutoffs, true
}

// latest returns the tenant's last memoized cutoffs whatever part set they were computed for, and
// whether that is the given one.
func (c *sizeRetentionCache) latest(t signal.TenantID, parts uint64) (bySignal, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e := c.byTenant[t]

	return e.decision.cutoffs, e.parts == parts
}

func (c *sizeRetentionCache) store(t signal.TenantID, parts uint64, cutoffs bySignal) {
	c.storeDecision(t, parts, c.revision(t), sizeRetentionDecision{cutoffs: cutoffs})
}

func (c *sizeRetentionCache) lookupDecision(t signal.TenantID, parts uint64) (sizeRetentionDecision, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.byTenant[t]
	return e.decision, ok && e.parts == parts
}

func (c *sizeRetentionCache) revision(t signal.TenantID) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if revision, ok := c.revisions[t]; ok {
		return revision
	}
	if c.revisions == nil {
		c.revisions = make(map[signal.TenantID]uint64)
	}
	// A later resolution must get a fresh revision even if its readers survived pruning.
	c.nextRevision++
	c.revisions[t] = c.nextRevision
	return c.nextRevision
}

func (c *sizeRetentionCache) storeDecision(t signal.TenantID, parts, revision uint64, decision sizeRetentionDecision) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.revisions[t] != revision {
		return false
	}
	if c.byTenant == nil {
		c.byTenant = make(map[signal.TenantID]sizeRetentionEntry)
	}
	c.byTenant[t] = sizeRetentionEntry{parts: parts, decision: decision}
	return true
}

// forget invalidates the tenant's cutoffs and cached part sizes after erasure coding
// changes the stored objects without publishing new part identities.
func (c *sizeRetentionCache) forget(t signal.TenantID) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.byTenant, t)
	delete(c.revisions, t)
}

// retain drops every tenant outside keep, so tenants this node no longer holds (rebalance, a
// policy that stopped setting a budget) do not pin entries.
func (c *sizeRetentionCache) retain(keep map[signal.TenantID]struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	maps.DeleteFunc(c.byTenant, func(t signal.TenantID, _ sizeRetentionEntry) bool {
		_, ok := keep[t]

		return !ok
	})
	maps.DeleteFunc(c.revisions, func(t signal.TenantID, _ uint64) bool {
		_, ok := keep[t]
		return !ok
	})
}

// partSetFingerprint hashes the identity of every part this node holds for tenant t, across the
// signals a budget covers and across shards, together with the budgets the cutoffs are resolved
// against. It reads the engines' in-memory part lists ([engine.Engine.Parts]) — no backend I/O — so
// it is cheap enough to run on every maintenance cycle as the guard on the expensive enumeration.
//
// It walks exactly the signals [Storage.sizedParts] measures, so an unbudgeted signal's churn
// neither invalidates the memo nor costs a walk. Part prefixes carry the signal ({tenant}/metrics,
// /logs, …), so two signals' parts cannot cancel each other in the XOR.
//
// Engine maps iterate in random order, so parts are combined with XOR (order-independent); the part
// count and every budget are folded in afterwards — a budget that moves must invalidate the entry,
// including a per-signal one.
func (s *Storage) partSetFingerprint(t signal.TenantID, b sizeBudgets) uint64 {
	var mix, count uint64

	if b.covers(signal.Metric) {
		for tid, eng := range s.engineSnapshotByTenant() {
			if tenantOfShard(tid) != t {
				continue
			}

			for _, p := range eng.Parts() {
				mix ^= hashPartID(p.ID, p.MaxTime)
				count++
			}
		}
	}

	for _, sig := range recordSignals {
		if !b.covers(sig) {
			continue
		}

		for tid, eng := range s.recordEngineSnapshot(sig) {
			if tenantOfShard(tid) != t {
				continue
			}

			for _, p := range eng.Parts() {
				mix ^= hashPartID(p.ID, p.MaxTime)
				count++
			}
		}
	}

	h := hashUint64(hashUint64(mix, count), uint64(b.pooled))
	for _, n := range b.perSignal {
		h = hashUint64(h, uint64(n))
	}

	return h
}

// FNV-1a, inlined so hashing a part list allocates nothing.
const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// hashPartID hashes one part's identity: its object prefix and upper time bound (both fixed for the
// life of the part, and both inputs to the cutoff).
func hashPartID(id string, maxTime int64) uint64 {
	h := fnvOffset64
	for i := range len(id) {
		h ^= uint64(id[i])
		h *= fnvPrime64
	}

	return hashUint64(h, uint64(maxTime))
}

func hashUint64(h, v uint64) uint64 {
	for range 8 {
		h ^= v & 0xff
		h *= fnvPrime64
		v >>= 8
	}

	return h
}
