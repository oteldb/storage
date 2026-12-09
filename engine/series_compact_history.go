package engine

import (
	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/mergeplan"
)

const maxDescriptorMergeInputs = 8

type descriptorMergeAttempt struct {
	inputs    [maxDescriptorMergeInputs][32]byte
	count     int
	allowance int64
}

type descriptorMergeHistory struct {
	attempts  [maxDescriptorMergeInputs]descriptorMergeAttempt
	next      int
	probes    int
	allowance int64
	parked    map[[32]byte]struct{}
}

func (h *descriptorMergeHistory) remember(attempt descriptorMergeAttempt) {
	h.attempts[h.next] = attempt
	h.next = (h.next + 1) % len(h.attempts)
}

func (e *Engine) pickDescriptorMerge(candidates []*seriesRootHandle, remaining int, allowance int64) (
	[]*seriesRootHandle, int64, descriptorMergeAttempt,
) {
	var best []*seriesRootHandle
	var bestScratch int64
	var bestAttempt descriptorMergeAttempt
	var bestScore mergeplan.Score
	backedOff := e.seriesNoGain.backedOff(candidates, allowance)
	streaming := backend.StreamsWrites(e.cfg.Backend)
	for lo := 0; lo+1 < len(candidates) && lo < maxDescriptorMergeInputs; lo++ {
		last := min(len(candidates), lo+remaining, lo+maxDescriptorMergeInputs)
		for hi := lo + 2; hi <= last; hi++ {
			sources, scratch := boundedSeriesSources(candidates[lo:hi], allowance)
			if len(sources) != hi-lo {
				break
			}
			attempt := descriptorMergeAttempt{count: len(sources), allowance: allowance - scratch}
			var size int64
			oldest := sources[0].binding.Prefix
			for i, source := range sources {
				attempt.inputs[i] = source.binding.ManifestDigest
				size = buildbudget.Add(size, source.run.StoredBytes())
				oldest = min(oldest, source.binding.Prefix)
			}
			if e.seriesNoGain.contains(attempt) {
				continue
			}
			outputs := 1
			if streaming {
				outputs = descriptorOutputUpperBound(sources, attempt.allowance)
			}
			if backedOff && (!streaming || outputs >= len(sources)) {
				continue
			}
			// An uncertain candidate can still reduce by one if its inputs share IDs.
			score := mergeplan.NewScore(max(1, len(sources)-outputs), size, oldest)
			if score.BetterThan(bestScore) {
				best, bestScratch, bestAttempt, bestScore = sources, scratch, attempt, score
			}
		}
	}
	return best, bestScratch, bestAttempt
}

func (h *descriptorMergeHistory) rejected(attempt descriptorMergeAttempt, live []*seriesRootHandle, allowance int64) {
	h.remember(attempt)
	h.probes++
	if !mergeplan.SpeculationExhausted(h.probes, 0) {
		return
	}
	h.allowance = allowance
	h.parked = make(map[[32]byte]struct{}, len(live))
	for _, source := range live {
		h.parked[source.binding.ManifestDigest] = struct{}{}
	}
}

func (h *descriptorMergeHistory) backedOff(live []*seriesRootHandle, allowance int64) bool {
	if allowance > h.allowance {
		h.probes, h.allowance, h.parked = 0, allowance, nil
	}
	if len(h.parked) == 0 {
		return false
	}
	var old, fresh int64
	for _, source := range live {
		if _, ok := h.parked[source.binding.ManifestDigest]; ok {
			old = buildbudget.Add(old, source.run.StoredBytes())
		} else {
			fresh = buildbudget.Add(fresh, source.run.StoredBytes())
		}
	}
	if fresh < old {
		return true
	}
	h.probes, h.parked = 0, nil
	return false
}

func (h *descriptorMergeHistory) contains(attempt descriptorMergeAttempt) bool {
	for i := range h.attempts {
		if h.attempts[i] == attempt {
			return true
		}
	}
	return false
}
