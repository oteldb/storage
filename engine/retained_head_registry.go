package engine

import (
	"context"
	"slices"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/memsize"
)

type retainedGenerationRegistry struct {
	index     *series.Index
	view      series.View
	refs      []uint32
	stateRefs []uint32
	proofs    descriptorProofs
	published []uint64
}

func (e *Engine) enableRetainedRegistry() {
	if e.cfg.SeparateSeries && e.fixedHeadRotation() &&
		(e.commitOwnedRotation() || e.standaloneAssignedHeads()) && e.retainedRegistryLimit() > 0 {
		e.head.sampleRefs = []uint32{}
		e.head.samples = nil
	}
}

func (e *Engine) retainedRegistryLimit() int64 {
	rotatingBytes := 2 * e.pressureRotationBytes()
	available := e.cfg.ResidentHeadBytes - rotatingBytes
	if e.standaloneAssignedHeads() {
		available = e.residentHeadTarget() - rotatingBytes
		if e.cfg.RetainedHeadIdentityBytes == 0 {
			return available
		}
	}
	return min(e.cfg.RetainedHeadIdentityBytes, available)
}

func (h *head) sampleRegistrationBytes() int64 {
	if h.sampleRefs == nil {
		return 0
	}
	return memsize.Slice(h.sampleRefs) + h.buffers.sizeBytes()
}

func (e *Engine) activeRotationReachedLocked() bool {
	h := e.head
	limit := e.pressureRotationBytes()
	owned := h.ownedIdentityBytes()
	if h.sampleRefs == nil {
		return owned+h.bytes >= limit
	}
	samples := h.sampleRegistrationBytes()
	registry := owned - samples
	return registry >= e.retainedRegistryLimit() ||
		h.bytes+samples+max(0, registry-h.registryAtRotation) >= limit
}

func (e *Engine) freezeGenerationRegistry(frozen *head) *retainedGenerationRegistry {
	h := e.head
	if h.sampleRefs == nil {
		h.swapGenerationIdentity(frozen)
		return nil
	}
	registry := h.ownedIdentityBytes() - h.sampleRegistrationBytes()
	if registry >= e.retainedRegistryLimit() {
		h.swapGenerationIdentity(frozen)
		h.registryAtRotation = 0
		return nil
	}
	view := h.series.View()
	proofs := h.descriptorProofs
	proofs.bits = slices.Clone(proofs.bits)
	retained := &retainedGenerationRegistry{
		index: h.series, view: view, refs: h.sampleRefs, stateRefs: h.stateRefs, proofs: proofs,
	}
	// Appending to the live registry can replace a slice that this generation still pins.
	frozen.snapshotBytes = view.BackingBytes() + memsize.Slice(retained.stateRefs) + memsize.Slice(retained.refs) +
		memsize.Slice(proofs.bits) + int64(registryProofWords(view.Len()))*8 + memsize.Of[retainedGenerationRegistry]()
	h.registryAtRotation = registry
	return retained
}

func registryProofWords(n int) int { return (n + 63) / 64 }

func (r *retainedGenerationRegistry) buildProof() {
	r.published = make([]uint64, registryProofWords(r.view.Len()))
	for _, ref := range r.refs {
		r.published[ref/64] |= 1 << (ref % 64)
	}
}

func (e *Engine) confirmRetainedRegistry(r *retainedGenerationRegistry) {
	if r != nil && r.index == e.head.series {
		e.head.descriptorProofs.merge(r.published, e.seriesTable.membershipLineage())
	}
}

func (r *retainedGenerationRegistry) sortedRuns(ctx context.Context, refs []uint32) ([][]uint32, error) {
	runs := make([][]uint32, 0, (len(refs)+identityOrderBatch-1)/identityOrderBatch)
	for len(refs) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := min(len(refs), identityOrderBatch)
		run := refs[:n:n]
		sortIdentityRefs(r.view, run)
		runs = append(runs, run)
		refs = refs[n:]
	}
	return runs, ctx.Err()
}
