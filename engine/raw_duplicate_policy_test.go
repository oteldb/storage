package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestRawDuplicateCompactionPolicyReopen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		relax         bool
		unknownNewer  bool
		wantMerge     bool
		wantDuplicate float64
	}{
		{name: "last write wins", wantDuplicate: maxMergeParts},
		{name: "any raw winner", relax: true, wantMerge: true, wantDuplicate: maxMergeParts - 1},
		{name: "unknown layout retains precedence", relax: true, unknownNewer: true, wantDuplicate: maxMergeParts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := pressureDrainReplay(t, func(context.Context, int64, bool) (func(), bool, error) {
				return func() {}, true, nil
			})
			e.cfg.RelaxRawMergeDuplicateOrder = tc.relax
			value := func() float64 {
				t.Helper()
				it, err := e.Fetch(t.Context(), fetch.Request{Start: 100, End: 100})
				require.NoError(t, err)
				batches, err := fetch.Drain(t.Context(), it)
				require.NoError(t, err)
				require.Len(t, batches, 1)
				require.Len(t, batches[0].Values, 1)
				return batches[0].Values[0]
			}
			require.InDelta(t, maxMergeParts, value(), 0)
			if tc.unknownNewer {
				e.parts[len(e.parts)-1].rollupKnown = false
			}
			changed, err := e.MergeSamplesStep(t.Context(), MergeOptions{Background: true})
			require.NoError(t, err)
			require.Equal(t, tc.wantMerge, changed)
			wantParts := maxMergeParts + 1
			if tc.wantMerge {
				wantParts = 2
			}
			require.Equal(t, wantParts, e.PartCount())
			require.NoError(t, e.LoadParts(t.Context()))
			require.InDelta(t, tc.wantDuplicate, value(), 0)
		})
	}
}

func TestRawDuplicateCompactionKeepsOrderingVetoes(t *testing.T) {
	t.Parallel()
	a := localityPart(1, 2, 1)
	b := localityPart(1, 2, 1)
	a.prefix, b.prefix = "metrics/001", "metrics/002"
	a.minTime, a.maxTime, b.minTime, b.maxTime = 100, 100, 100, 100
	a.rollupKnown, b.rollupKnown = true, true
	selected := []*part{a}
	e := &Engine{
		cfg:        Config{DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2},
		parallel:   &parallelHead{},
		parts:      []*part{a, b},
		mergeNames: &mergePartNames{floor: "metrics/003", ceiling: "metrics/004", allowRawOverlap: true},
	}
	require.Empty(t, e.pressureMergeBlockerLocked(selected, nil).reason)
	b.rollup = []DownsampleTier{{Before: 200, Interval: 10, Agg: signal.AggSum}}
	require.Equal(t, "newer_readable", e.pressureMergeBlockerLocked(selected, nil).reason)
	e.mergeNames.floor = a.prefix
	require.Equal(t, "output_namespace", e.pressureMergeBlockerLocked(selected, nil).reason)
}
