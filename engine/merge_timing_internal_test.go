package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
)

func TestSmallMergeTimingReleases(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"flush", "deadline", "backlog", "forced", "retention", "manual"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			now := time.Unix(100, 0)
			e := &Engine{cfg: Config{SeparateSeries: true, Now: func() time.Time { return now }}}
			opts := MergeOptions{Background: true}
			selected := make([]*part, smallMergeMaxInputs)
			live := selected
			require.True(t, e.shouldHoldSmallMerge(opts, selected, live, 0))

			now = now.Add(time.Second)
			require.True(t, e.shouldHoldSmallMerge(opts, selected, live, 0))
			switch name {
			case "flush":
				e.flushedEpoch++
			case "deadline":
				now = now.Add(smallMergeDeadline)
			case "backlog":
				live = make([]*part, smallMergeLowBacklog+1)
			case "forced":
				opts.Force = true
			case "retention":
				opts.RetainFrom = 1
			case "manual":
				opts.Background = false
			}
			require.False(t, e.shouldHoldSmallMerge(opts, selected, live, 0))
		})
	}
}

func TestSmallNumericMergeProgressesWithoutAnotherFlush(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := separateCatalogEngine(be)
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	now := time.Unix(100, 0)
	e.cfg.Now = func() time.Time { return now }

	s := benchSeries(1)
	for i := range smallMergeMaxInputs {
		ok, err := e.Append(s, int64(i+1), float64(i))
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
	}
	opts := MergeOptions{Background: true}
	changed, err := e.MergeSamplesStep(ctx, opts)
	require.NoError(t, err)
	require.False(t, changed)
	require.False(t, e.MergeDeferred())
	require.Equal(t, smallMergeMaxInputs, e.PartCount())
	require.Equal(t, "timing_hold", e.LastMergePlan().Outcome)
	now = now.Add(smallMergeDeadline)
	changed, err = e.MergeSamplesStep(ctx, opts)
	require.NoError(t, err)
	require.True(t, changed)
	require.Less(t, e.PartCount(), smallMergeMaxInputs)
}
