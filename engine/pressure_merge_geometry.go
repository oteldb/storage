package engine

import (
	"cmp"
	"context"
	"slices"
)

func rawBackgroundMerge(opts MergeOptions) bool {
	return opts.Background && !opts.Force && opts.RetainFrom <= 0 &&
		opts.Recompress == nil && len(opts.Precision) == 0 && len(opts.Downsample) == 0
}

// noteSizeLimitedPressureMerge advances the size waiver only after finding a precedence-safe plan
// that fits the hard limits. An order veto alone may just mean a frozen generation is still building.
func (e *Engine) noteSizeLimitedPressureMerge(ctx context.Context, cohorts []mergeCohort, src, readable []*part,
	opts MergeOptions, capBytes int64, turn uint64, allowance int64, stamp uint64,
) bool {
	if !rawBackgroundMerge(opts) || e.idleMerges.Load() >= mergeIdleRounds {
		return false
	}
	pass := e.pressureSearchPass(&e.pressureWaiver, src, readable, opts, capBytes, stamp, true)
	candidate, err := e.selectMergeInputs(ctx, cohorts, readable, opts, capBytes, mergeIdleRounds, turn, allowance, nil, nil, pass)
	if candidate.retrySearch {
		return true
	}
	if err == nil && len(candidate.parts) >= minMergeParts && len(candidate.tiers) == 0 &&
		!slices.ContainsFunc(candidate.parts, func(p *part) bool { return activeTiers(p.rollup) }) &&
		pressureMergeSuffixQualifies(candidate.parts, candidate.capBytes, mergeIdleRounds) &&
		!pressureMergeSuffixQualifies(candidate.parts, candidate.capBytes, 0) &&
		e.pressureMergeSelectionAllowed(candidate.parts) {
		e.idleMerges.Add(1)
		return true
	}
	return false
}

// geometry tries size-tiered runs inside independent time or series ranges. The ordinary candidate
// pins the cohort and bucket when it is safe, so this pass cannot displace an older bucket.
func (s *pressureMergeSearch) geometry(cohorts []mergeCohort, ordinary boundedMergeSelection) boundedMergeSelection {
	hint := s.anchor
	if hint == nil && len(ordinary.parts) > 0 {
		hint = ordinary.parts[0]
	}
	probes := maxMergeParts
	for i := range cohorts {
		c := &cohorts[(s.turn+uint64(i))%uint64(len(cohorts))]
		if len(c.layout) > 0 || hint != nil && !slices.Contains(c.parts, hint) {
			continue
		}
		for _, level := range mergeLadder {
			_, groups := partitionGroupsBefore(c.parts, level, s.newest)
			for _, group := range groups {
				if hint != nil && !slices.Contains(group, hint) {
					continue
				}
				best := s.geometryGroup(group, ordinary, &probes)
				if len(best.parts) > 0 || probes == 0 {
					return best
				}
				if len(ordinary.parts) > 0 {
					return boundedMergeSelection{}
				}
			}
		}
	}
	return boundedMergeSelection{}
}

func (s *pressureMergeSearch) geometryGroup(group []*part, ordinary boundedMergeSelection, probes *int) boundedMergeSelection {
	var best boundedMergeSelection
	for _, regions := range [][][]*part{pressureTimeRegions(group), pressureSeriesRegions(group)} {
		for i := range regions {
			region := regions[(s.turn+uint64(i))%uint64(len(regions))]
			if len(region) < minMergeParts || s.anchor != nil && !slices.Contains(region, s.anchor) {
				continue
			}
			if *probes == 0 {
				return best
			}
			*probes--
			if s.anchor != nil {
				// Repricing still needs the newest input of the already selected region.
				if candidate := s.group(region, region, s.opts, nil); betterPressureRun(candidate.parts, best.parts) {
					best = candidate
				}
				continue
			}
			parts := pickMergeRunLimited(region, s.capBytes, s.idle, s.maxInputs)
			if !betterPressureRun(parts, ordinary.parts) || !betterPressureRun(parts, best.parts) {
				continue
			}
			anchor := newestMergePart(parts)
			if !s.engine.pressureMergeSelectionAllowed(parts) {
				continue
			}
			slices.SortFunc(parts, func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) })
			best = boundedMergeSelection{parts: parts, capBytes: s.capBytes, orderAnchor: anchor}
		}
	}
	return best
}

func betterPressureRun(parts, existing []*part) bool {
	if len(parts) < minMergeParts || len(parts) < len(existing) {
		return false
	}
	if len(existing) < minMergeParts {
		return true
	}
	cost := float64(partsBytes(parts)) / float64(len(parts)-1)
	previous := float64(partsBytes(existing)) / float64(len(existing)-1)
	return cost < previous || cost == previous && len(parts) > len(existing)
}

func pressureTimeRegions(parts []*part) (regions [][]*part) {
	ordered := slices.Clone(parts)
	slices.SortStableFunc(ordered, func(a, b *part) int { return cmp.Compare(a.minTime, b.minTime) })
	for first := 0; first < len(ordered); {
		last, high := first+1, ordered[first].maxTime
		for last < len(ordered) && ordered[last].minTime <= high {
			high = max(high, ordered[last].maxTime)
			last++
		}
		if last-first < len(ordered) {
			regions = append(regions, ordered[first:last])
		}
		first = last
	}
	return regions
}

func pressureSeriesRegions(parts []*part) (regions [][]*part) {
	ordered := orderedMergeRanges(parts)
	if len(ordered) != len(parts) {
		return nil
	}
	for first := 0; first < len(ordered); {
		last, high := first+1, ordered[first].last
		for last < len(ordered) && ordered[last].first.Compare(high) <= 0 {
			if ordered[last].last.Compare(high) > 0 {
				high = ordered[last].last
			}
			last++
		}
		if last-first < len(ordered) {
			region := make([]*part, 0, last-first)
			for _, r := range ordered[first:last] {
				region = append(region, r.part)
			}
			regions = append(regions, region)
		}
		first = last
	}
	return regions
}
