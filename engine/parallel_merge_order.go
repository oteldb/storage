package engine

import (
	"cmp"
	"context"
	"slices"
)

func (e *Engine) selectParallelMergeInputs(
	ctx context.Context, first numericMergeJob, eligible, readable []*part, capBytes int64, turn uint64,
	conflicts func(numericMergeBounds) bool,
) (boundedMergeSelection, []mergeCohort) {
	opts := first.opts
	idle := e.mergeIdle(opts)
	cohorts := mergeCohorts(eligible, readable)
	selection, err := e.selectBoundedMergeWithAllowance(ctx, cohorts, readable, opts, capBytes, idle, turn, first.selection.allowance)
	if reason := numericParallelRejection(selection, conflicts, err); reason != "" {
		e.recordNumericParallelDecline(ctx, "parallel_"+reason, selection.plan, len(eligible), err)
		return boundedMergeSelection{}, nil
	}
	if !e.twoPressureGenerations() || !rawBackgroundMerge(opts) || selection.orderAnchor != nil {
		return selection, cohorts
	}
	repaired, blocker := e.repairParallelMergeOrder(selection.parts, eligible, selection.capBytes, idle, conflicts)
	if blocker.reason != "" {
		e.recordNumericParallelDecline(ctx, "parallel_order_"+blocker.reason, selection.plan, len(eligible), nil)
		e.logParallelOrderBlocker(ctx, first.selection, selection, blocker)
		return boundedMergeSelection{}, nil
	}
	if len(repaired) == 0 {
		return selection, cohorts
	}

	// Reprice and validate watermarks only within the repaired inventory.
	cohorts = mergeCohorts(repaired, readable)
	selection, err = e.selectMergeInputsWithAnchor(ctx, cohorts, readable, opts, capBytes,
		idle, turn, selection.allowance, nil, newestMergePart(repaired))
	if reason := numericParallelRejection(selection, conflicts, err); reason != "" {
		e.recordNumericParallelDecline(ctx, "parallel_repair_"+reason, selection.plan, len(eligible), err)
		return boundedMergeSelection{}, nil
	}
	return selection, cohorts
}

func (e *Engine) parallelOrderBlocker(parts []*part) pressureMergeBlocker {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.pressureMergeBlockerLocked(parts, nil)
}

// repairParallelMergeOrder closes a raw secondary candidate over omitted newer parts.
// Only this job's unclaimed inputs may enter it. Repricing and publication check it again.
func (e *Engine) repairParallelMergeOrder(
	parts, eligible []*part, capBytes int64, idle int, conflicts func(numericMergeBounds) bool,
) ([]*part, pressureMergeBlocker) {
	original := e.parallelOrderBlocker(parts)
	if original.reason != "newer_readable" {
		return nil, original
	}
	blocker := original
	compare := func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) }
	ordered := slices.Clone(eligible)
	slices.SortFunc(ordered, compare)
	run := slices.Clone(parts)
	slices.SortFunc(run, compare)
	for range maxMergeParts {
		if blocker.reason != "newer_readable" {
			return nil, original
		}
		i, found := slices.BinarySearchFunc(ordered, blocker.prefix, func(p *part, prefix string) int {
			return cmp.Compare(p.prefix, prefix)
		})
		if !found {
			return nil, original
		}
		p := ordered[i]
		// At full fan-in, replace the oldest input. The reported blocker is strictly
		// newer than it, so full runs advance and no removed input can become a blocker.
		if len(run) == maxMergeParts {
			run = run[1:]
		}
		j, selected := slices.BinarySearchFunc(run, p, compare)
		if selected {
			return nil, original
		}
		run = slices.Insert(run, j, p)
		if conflicts(numericBounds(run...)) ||
			!parallelNumericGroup(boundedMergeSelection{parts: run}) ||
			!pressureMergeSuffixQualifies(run, capBytes, idle) {
			return nil, original
		}
		blocker = e.parallelOrderBlocker(run)
		if blocker.reason == "" {
			return run, blocker
		}
	}
	return nil, original
}
