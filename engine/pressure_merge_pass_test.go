package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/timebucket"
)

func TestPressureMergeSearchResumesAfterUnrelatedPublication(t *testing.T) {
	t.Parallel()
	e := &Engine{
		cfg:      Config{DiskSeries: true, AsyncPressureFlush: true, PressureGenerations: 2},
		parallel: &parallelHead{},
	}
	add := func(prefix string, ts, bytes int64) *part {
		p := localityPart(1, 2, bytes)
		p.prefix, p.minTime, p.maxTime = prefix, ts, ts
		e.parts = append(e.parts, p)
		return p
	}
	a := add("a", 100, 16<<20)
	b := add("b", 100, 16<<20)
	c := add("c", 200, 16<<20)
	d := add("d", 200, 128<<20)
	group := []*part{a, b, c, d}

	opts := MergeOptions{Background: true}
	search := func() (boundedMergeSelection, bool) {
		pass := e.pressureSearchPass(&e.pressureSearch, e.parts, e.parts, opts, 2<<30, 0, false)
		s := pressureMergeSearch{engine: e, readable: e.parts, opts: opts, capBytes: 2 << 30,
			maxInputs: 2, remaining: 1, pass: pass}
		return s.resumeGroup(group, group, opts, nil, mergeLadder[0], 0), pass.paused
	}
	for i := range 3 {
		selection, paused := search()
		if i == 2 {
			require.Equal(t, []*part{a, b}, selection.parts)
			require.False(t, paused)
			break
		}
		require.Empty(t, selection.parts)
		require.True(t, paused)
		if i == 0 {
			add("e", timebucket.Top()+1, 16<<20)
		}
	}

	// A relevant publication invalidates the search even if the candidate list is unchanged.
	add("f", 100, 16<<20)
	selection, paused := search()
	require.Empty(t, selection.parts)
	require.True(t, paused)
}
