package engine

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/signal"
)

type capturedParallelPart struct {
	Time  [2]int64  `json:"time"`
	Bytes int64     `json:"bytes"`
	First [2]uint64 `json:"first"`
	Last  [2]uint64 `json:"last"`
}

func (p capturedParallelPart) bounds() numericMergeBounds {
	return numericMergeBounds{
		lo: p.Time[0], hi: p.Time[1], bounded: true,
		first: signal.SeriesID{Hi: p.First[0], Lo: p.First[1]},
		last:  signal.SeriesID{Hi: p.Last[0], Lo: p.Last[1]},
	}
}

func TestParallelRepairCapturedBlockers(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/captured_parallel_repair.json")
	require.NoError(t, err)
	var cases []struct {
		Name            string                 `json:"name"`
		CapBytes        int64                  `json:"capBytes"`
		FirstJob        capturedParallelPart   `json:"firstJob"`
		Parts           []capturedParallelPart `json:"parts"`
		Seed            []int                  `json:"seed"`
		Blocker         int                    `json:"blocker"`
		BlockerEligible bool                   `json:"blockerEligible"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.Len(t, cases, 2)

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			// Captured frontier immediately before the terminal veto. Prefixes retain
			// publication order, timestamps retain their positions within the day.
			parts := make([]*part, 0, len(tc.Parts))
			for i, p := range tc.Parts {
				b := p.bounds()
				parts = append(parts, &part{
					prefix: fmt.Sprintf("metrics/%03d", i), minTime: b.lo, maxTime: b.hi, diskBytes: p.Bytes,
					index: partIndex{ids: []signal.SeriesID{b.first, b.last}},
				})
			}
			seed := make([]*part, 0, len(tc.Seed))
			for _, i := range tc.Seed {
				seed = append(seed, parts[i])
			}
			blocking := parts[tc.Blocker]
			eligible := parts
			if !tc.BlockerEligible {
				eligible = seed
			}
			e := &Engine{
				cfg:      Config{DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2},
				parallel: &parallelHead{},
				parts:    parts,
			}
			conflicts := func(b numericMergeBounds) bool { return !tc.FirstJob.bounds().independent(b) }
			require.Len(t, seed, maxMergeParts)
			require.False(t, conflicts(numericBounds(seed...)))
			require.Equal(t, !tc.BlockerEligible, conflicts(numericBounds(blocking)))
			require.Equal(t, blocking.prefix, e.parallelOrderBlocker(seed).prefix)

			repaired, veto := e.repairParallelMergeOrder(seed, eligible, tc.CapBytes, 0, conflicts)
			require.Empty(t, repaired)
			require.Equal(t, "newer_readable", veto.reason)
			require.Equal(t, blocking.prefix, veto.prefix)

			if tc.BlockerEligible {
				next := append(slices.Clone(seed[1:]), blocking)
				require.False(t, conflicts(numericBounds(next...)))
				require.True(t, e.pressureMergeSelectionAllowed(next))
				require.LessOrEqual(t, partsBytes(next), tc.CapBytes)
				smallest, largest := next[0].sizeBytes(), next[0].sizeBytes()
				for _, p := range next {
					require.False(t, sealed(p, tc.CapBytes))
					smallest = min(smallest, p.sizeBytes())
					largest = max(largest, p.sizeBytes())
				}
				require.Less(t, buildbudget.Mul(smallest, int64(len(next))), largest)
				require.False(t, pressureMergeSuffixQualifies(next, tc.CapBytes, 0))
			}
		})
	}
}
