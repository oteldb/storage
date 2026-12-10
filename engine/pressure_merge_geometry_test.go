package engine

import (
	"cmp"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPressureMergeRegroupsInterleavedParts(t *testing.T) {
	t.Parallel()
	const capBytes = 2 << 30
	for _, axis := range []string{"time", "series"} {
		t.Run(axis, func(t *testing.T) {
			t.Parallel()
			e := &Engine{
				cfg:      Config{DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2},
				parallel: &parallelHead{},
			}
			add := func(lane int, bytes int64) {
				first, from := uint64(0), int64(1000)
				if axis == "series" {
					first += uint64(lane * 200)
				} else {
					from += int64(lane * 2000)
				}
				p := localityPart(first, first+100, bytes)
				p.minTime, p.maxTime = from, from+1000
				p.prefix = fmt.Sprintf("geometry/%03d", len(e.parts))
				e.parts = append(e.parts, p)
			}
			const inputsPerLane = 24
			for range inputsPerLane {
				for lane := range 3 {
					add(lane, 16<<20)
				}
			}
			add(2, 768<<20)
			opts := MergeOptions{Background: true}
			seed := e.parts
			claimed := 0
			for turn := range uint64(2) {
				selection := e.pressureMergePlan(mergeCohorts(seed, e.parts), e.parts, opts, capBytes, 0, turn, maxMergeParts, nil, nil)
				require.Len(t, selection.parts, inputsPerLane)
				require.True(t, e.pressureMergeSelectionAllowed(selection.parts))
				require.True(t, pressureMergeSuffixQualifies(selection.parts, capBytes, 0))
				require.Same(t, selection.parts[len(selection.parts)-1], selection.orderAnchor)
				require.True(t, slices.IsSortedFunc(selection.parts, func(a, b *part) int { return cmp.Compare(a.prefix, b.prefix) }))
				repriced := e.pressureMergePlan(mergeCohorts(seed, e.parts), e.parts, opts, capBytes, 0, turn,
					inputsPerLane/2, selection.orderAnchor, nil)
				require.Len(t, repriced.parts, inputsPerLane/2)
				require.Same(t, selection.orderAnchor, repriced.orderAnchor)
				require.True(t, e.pressureMergeSelectionAllowed(repriced.parts))
				claimed += len(selection.parts)
				// Exclude only the earlier job's inputs from candidate seeds. The precedence check
				// must still see the complete readable catalog.
				seed = slices.DeleteFunc(slices.Clone(seed), func(p *part) bool { return slices.Contains(selection.parts, p) })
			}
			require.Equal(t, 48, claimed)
		})
	}
}
