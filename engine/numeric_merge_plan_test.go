package engine

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/obs/obstest"
)

type numericPlanPart struct {
	lo, hi      int64
	first, last uint64
	size        int64
}

func numericPlanFixture(specs ...numericPlanPart) []*part {
	parts := make([]*part, 0, len(specs))
	for i, s := range specs {
		size := s.size
		if size == 0 {
			size = 8 << 20
		}
		p := localityPart(s.first, s.last, size)
		if s.first == 0 && s.last == 0 {
			p.index = partIndex{} // An old part without trusted series bounds.
		}
		p.minTime, p.maxTime = s.lo, s.hi
		p.prefix = fmt.Sprintf("metrics/%03d", i)
		parts = append(parts, p)
	}
	return parts
}

func TestNumericMergePlanShuffledInventory(t *testing.T) {
	t.Parallel()
	older := numericPlanPart{lo: 0, hi: 29, first: 10, last: 20}
	newer := numericPlanPart{lo: 30, hi: 44, first: 10, last: 20}
	second := numericPlanPart{lo: 12, hi: 15, first: 30, last: 40}
	for _, tc := range []struct {
		name        string
		inputs      []numericPlanPart
		first       []int
		refuseGrant bool
		want        int
	}{
		{
			name:   "same hour disjoint timestamps with interleaved publication",
			inputs: []numericPlanPart{older, newer, older, newer},
			first:  []int{1, 3},
			want:   2,
		},
		{
			name:   "overlapping timestamps with disjoint series",
			inputs: []numericPlanPart{older, second, older, second},
			first:  []int{1, 3},
			want:   2,
		},
		{
			name: "touching timestamp bounds overlap",
			inputs: []numericPlanPart{older, older,
				{lo: 29, hi: 44, first: 10, last: 20}, {lo: 29, hi: 44, first: 10, last: 20}},
			first: []int{2, 3},
			want:  1,
		},
		{
			name:   "unknown series bounds cannot prove independence",
			inputs: []numericPlanPart{older, older, {lo: 12, hi: 15}, {lo: 12, hi: 15}},
			first:  []int{2, 3},
			want:   1,
		},
		{
			name: "inputs fit individually but combined output range overlaps",
			inputs: []numericPlanPart{
				{lo: 0, hi: 5, first: 10, last: 20}, second,
				{lo: 10, hi: 20, first: 10, last: 20}, {lo: 10, hi: 20, first: 10, last: 20},
			},
			first: []int{2, 3},
			want:  1,
		},
		{
			name: "a contained newer part can join the second job",
			inputs: []numericPlanPart{older, newer, older,
				{lo: 0, hi: 0, first: 10, last: 20}, newer},
			first: []int{1, 4},
			want:  2,
		},
		{
			name: "newer required part reaches into the first job",
			inputs: []numericPlanPart{older, older,
				{lo: 0, hi: 30, first: 10, last: 20}, newer, newer},
			first: []int{3, 4},
			want:  1,
		},
		{
			name:        "memory admission refuses the independent job",
			inputs:      []numericPlanPart{older, newer, older, newer},
			first:       []int{1, 3},
			refuseGrant: true,
			want:        1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parts := numericPlanFixture(tc.inputs...)
			first := []*part{parts[tc.first[0]], parts[tc.first[1]]}
			rng := rand.New(rand.NewPCG(81, 661))
			for run := range 12 {
				shuffled := slices.Clone(parts)
				rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
				jobs := planNumericJobsForTest(t, shuffled, first, tc.refuseGrant)
				require.Len(t, jobs, tc.want, "shuffle %d", run)
				if tc.want == 2 {
					require.ElementsMatch(t, slices.DeleteFunc(slices.Clone(parts), func(p *part) bool {
						return slices.Contains(first, p)
					}), jobs[1].selection.parts)
				}
			}
		})
	}
}

func planNumericJobsForTest(t *testing.T, inventory, first []*part, refuse bool) []numericMergeJob {
	t.Helper()
	monitor, _ := obstest.New(t)
	active := 1
	admissions := 0
	e := &Engine{
		cfg: Config{
			Obs: monitor, DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2,
			MergeAdmission: func(context.Context, int64, bool) (func(), bool, error) {
				admissions++
				if refuse {
					return nil, false, nil
				}
				active++
				require.LessOrEqual(t, active, 2)
				return func() { active-- }, true, nil
			},
		},
		parallel: &parallelHead{},
		parts:    slices.Clone(inventory),
	}
	// The catalog uses publication order. Shuffle discovery, then apply its normal ordering.
	e.sortPressureParts(e.parts)
	require.True(t, e.pressureMergeSelectionAllowed(first))
	seed := numericMergeJob{
		selection: boundedMergeSelection{parts: first, allowance: math.MaxInt64},
		opts:      MergeOptions{Background: true},
	}
	// The synthetic parts have no open readers. Use the planner's unlimited pricing path.
	jobs := e.numericMergeJobs(t.Context(), seed, e.parts, e.parts, 2<<30, 0, 2)
	for i := 1; i < len(jobs); i++ {
		job := &jobs[i]
		require.True(t, slices.IsSortedFunc(job.selection.parts, func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) }))
		require.True(t, e.pressureMergeSelectionAllowed(job.selection.parts))
		require.True(t, numericBounds(first...).independent(numericBounds(job.selection.parts...)))
		for _, p := range job.selection.parts {
			require.NotContains(t, first, p)
		}
		job.release()
	}
	require.Equal(t, 1, active, "planning must release declined grants")
	if refuse {
		require.Equal(t, 1, admissions)
	}
	return jobs
}

func TestNumericMergePlanCanIncludeContainedNewerPart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		sizes []int64
		want  int
	}{
		{name: "one newer part", sizes: []int64{16 << 20}, want: 2},
		{name: "two newer parts", sizes: []int64{16 << 20, 96 << 20}, want: 2},
		{name: "sealed newer part", sizes: []int64{1536 << 20}, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const capBytes = 2 << 30
			const largeSize = 768 << 20
			older := numericPlanPart{lo: 0, hi: 29, first: 10, last: 20}
			bridge := numericPlanPart{lo: 0, hi: 29, first: 15, last: 35, size: largeSize}
			unrelated := numericPlanPart{lo: 0, hi: 29, first: 30, last: 40, size: largeSize}
			newer := numericPlanPart{lo: 30, hi: 44, first: 10, last: 20}
			specs := make([]numericPlanPart, 1, maxMergeParts+4+len(tc.sizes))
			specs[0] = bridge
			for range maxMergeParts {
				specs = append(specs, older)
			}
			specs = append(specs, unrelated)
			for _, size := range tc.sizes {
				specs = append(specs, numericPlanPart{lo: 0, hi: 0, first: 10, last: 20, size: size})
			}
			specs = append(specs, newer, newer)
			parts := numericPlanFixture(specs...)
			first := parts[len(parts)-2:]
			required := parts[maxMergeParts+2 : len(parts)-2]
			e := &Engine{
				cfg:      Config{DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2},
				parallel: &parallelHead{},
				parts:    parts,
			}
			seed := pickMergeRun(parts[:len(parts)-2], capBytes, 0)
			veto := e.pressureMergeBlockerLocked(seed, nil)
			require.Equal(t, "newer_readable", veto.reason)
			require.Equal(t, required[0].prefix, veto.prefix)

			rng := rand.New(rand.NewPCG(81, 661))
			shuffled := slices.Clone(parts)
			for range 12 {
				rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
				jobs := planNumericJobsForTest(t, shuffled, first, false)
				require.Len(t, jobs, tc.want)
				if tc.want == 2 {
					// Keep fan-in and bounds by replacing the oldest inputs with the blockers.
					want := slices.Concat(parts[1+len(required):1+maxMergeParts], required)
					require.Len(t, jobs[1].selection.parts, len(want))
					for i, part := range want {
						require.Same(t, part, jobs[1].selection.parts[i])
					}
					require.Equal(t, numericBounds(seed...), numericBounds(jobs[1].selection.parts...))
				}
			}
		})
	}
}
