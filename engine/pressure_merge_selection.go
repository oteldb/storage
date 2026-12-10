package engine

import (
	"cmp"
	"slices"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/mergeplan"
)

func (e *Engine) pressureMergePlan(
	cohorts []mergeCohort, readable []*part, opts MergeOptions, capBytes int64, idle int,
	turn uint64, maxInputs int, anchor *part, pass *pressureSearchPass,
) boundedMergeSelection {
	ordinary := cohortRunPlanLimited(cohorts, readable, opts, capBytes, idle, turn, maxInputs)
	if !e.twoPressureGenerations() {
		return ordinary
	}
	ordinaryAllowed := anchor == nil && (len(ordinary.parts) == 0 || e.pressureMergeSelectionAllowed(ordinary.parts))
	if ordinaryAllowed && (len(ordinary.parts) == 0 || len(ordinary.parts) == maxInputs) {
		ordinary.orderAnchor = newestMergePart(ordinary.parts)
		return ordinary
	}
	search := pressureMergeSearch{engine: e, readable: readable, opts: opts, capBytes: capBytes,
		idle: idle, newest: newestSample(readable), maxInputs: maxInputs, anchor: anchor,
		turn: turn, remaining: maxMergeParts * maxMergeParts, pass: pass}
	if rawBackgroundMerge(opts) {
		var incumbent boundedMergeSelection
		if ordinaryAllowed {
			incumbent = ordinary
		}
		if selected := search.geometry(cohorts, incumbent); len(selected.parts) > 0 {
			return selected
		}
	}
	if ordinaryAllowed {
		ordinary.orderAnchor = newestMergePart(ordinary.parts)
		return ordinary
	}
	for i := range cohorts {
		c := &cohorts[(turn+uint64(i))%uint64(len(cohorts))]
		if selected := search.cohort(c); len(selected.parts) > 0 {
			return selected
		}
		if search.remaining == 0 {
			break
		}
	}
	if anchor != nil {
		// Memory repricing must not silently switch back to the vetoed older seed.
		return boundedMergeSelection{capBytes: ordinary.capBytes, orderAnchor: anchor}
	}
	// Preserve the order deferral when no verified selection was found.
	ordinary.retrySearch = pass != nil && pass.paused
	return ordinary
}

type pressureMergeSearch struct {
	engine           *Engine
	readable         []*part
	opts             MergeOptions
	capBytes, newest int64
	idle, maxInputs  int
	remaining        int
	turn             uint64
	anchor           *part
	pass             *pressureSearchPass
}

func (s *pressureMergeSearch) cohort(c *mergeCohort) boundedMergeSelection {
	if s.anchor != nil && !slices.Contains(c.parts, s.anchor) {
		return boundedMergeSelection{}
	}
	opts := s.opts
	var dropped []DownsampleTier
	opts.Downsample, dropped = resolvePolicy(c.history, s.readable, s.opts.Downsample)
	for _, level := range mergeLadder {
		starts, groups := partitionGroupsBefore(c.parts, level, s.newest)
		for j := range groups {
			i := len(groups) - 1 - j
			if s.pass != nil {
				i = j // Resume older ranges before freshly changed ones.
			}
			group := groups[i]
			if len(group) < minMergeParts {
				continue
			}
			var selected boundedMergeSelection
			if s.pass == nil {
				selected = s.group(group, c.parts, opts, dropped)
			} else {
				selected = s.resumeGroup(group, c.parts, opts, dropped, level, starts[i])
			}
			if len(selected.parts) > 0 {
				return selected
			}
			if s.remaining == 0 {
				if s.pass != nil {
					s.pass.paused = true
				}
				return boundedMergeSelection{}
			}
		}
	}
	return boundedMergeSelection{}
}

func (s *pressureMergeSearch) group(group, own []*part, opts MergeOptions, dropped []DownsampleTier) boundedMergeSelection {
	group = slices.Clone(group)
	slices.SortFunc(group, func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) })
	older := len(group) - minMergeParts
	for i := 0; i <= older; i++ {
		offset := i
		if i > 0 && s.anchor == nil {
			// Keep the newest prefix first and rotate the remaining probes across turns.
			offset = 1 + int((uint64(i-1)+s.turn*maxMergeParts)%uint64(older))
		}
		end := len(group) - offset
		if s.anchor != nil && group[end-1] != s.anchor {
			continue
		}
		for n := min(s.maxInputs, end); n >= minMergeParts; n-- {
			// Bound candidate count independently of the backlog size.
			if s.remaining == 0 {
				return boundedMergeSelection{}
			}
			s.remaining--
			if selected := s.selectRun(group[end-n:end], own, opts, dropped); len(selected.parts) > 0 {
				return selected
			}
		}
	}
	return boundedMergeSelection{}
}

func (s *pressureMergeSearch) resumeGroup(group, own []*part, opts MergeOptions, dropped []DownsampleTier,
	level, start int64,
) boundedMergeSelection {
	group = slices.Clone(group)
	slices.SortFunc(group, func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) })
	cursor := s.pass.cursor(level, start, group)
	var selected boundedMergeSelection
	status := cursor.Scan(len(group), minMergeParts, s.maxInputs, &s.remaining, func(lo, hi int) bool {
		selected = s.selectRun(group[lo:hi], own, opts, dropped)
		return len(selected.parts) > 0
	})
	s.pass.paused = status == mergeplan.Paused
	return selected
}

func (s *pressureMergeSearch) selectRun(run, own []*part, opts MergeOptions, dropped []DownsampleTier) boundedMergeSelection {
	if !pressureMergeSuffixQualifies(run, s.capBytes, s.idle) {
		return boundedMergeSelection{}
	}
	selected, tiers, closure := closeRollupSelection(run, own, s.readable, opts, s.maxInputs)
	if len(selected) < minMergeParts || !slices.Contains(selected, run[len(run)-1]) || !s.engine.pressureMergeSelectionAllowed(selected) {
		return boundedMergeSelection{}
	}
	outputCap := s.capBytes
	if closure {
		outputCap = 0
	}
	return boundedMergeSelection{parts: slices.Clone(selected), tiers: tiers, conflicting: dropped,
		capBytes: outputCap, orderAnchor: newestMergePart(selected)}
}

func newestMergePart(parts []*part) (newest *part) {
	for _, p := range parts {
		if newest == nil || p.prefix > newest.prefix {
			newest = p
		}
	}
	return newest
}

func (e *Engine) pressureMergeSelectionAllowed(parts []*part) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.pressureMergeOrderLocked(parts, nil) == nil
}

func pressureMergeSuffixQualifies(parts []*part, capBytes int64, idle int) bool {
	var total, largest int64
	smallest := parts[0].sizeBytes()
	for _, p := range parts {
		if sealed(p, capBytes) {
			return false
		}
		bytes := p.sizeBytes()
		total = buildbudget.Add(total, bytes)
		smallest, largest = min(smallest, bytes), max(largest, bytes)
	}
	if capBytes > 0 && total > capBytes {
		return false
	}
	if idle >= mergeIdleRounds || total <= smallRunBytes {
		return true
	}
	return buildbudget.Mul(smallest, int64(len(parts))) >= largest && float64(total)/float64(largest) >= minMergeMultiplier
}
