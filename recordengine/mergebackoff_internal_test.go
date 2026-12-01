package recordengine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/encoding/compress"
)

func TestParkedMergeBudget(t *testing.T) {
	t.Parallel()

	e := compressionEngine(t, []int64{1, 2}, []int64{3, 4}, []int64{5, 6})
	e.cfg.MergeCompression = compress.AlgorithmNone
	now := time.Unix(1, 0)
	e.cfg.Now = func() time.Time { return now }
	old := e.parts
	profile := e.mergeProfile()
	require.True(t, e.mergeFeedback.observe(old, old[:2], profile, 0, 2, false, discardedMergeBytesLimit, 0))
	opts := MergeOptions{Background: true}
	require.True(t, e.MergeShapeWith(opts).RewriteBackoff)
	require.Zero(t, e.MergeShapeWith(opts).Candidates)
	require.Positive(t, e.MergeShapeWith(opts).ForceCandidates)
	parts := e.PartPrefixes()

	now = now.Add(24 * time.Hour)
	changed, err := e.MergeStep(t.Context(), opts)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, parts, e.PartPrefixes())
	assert.Zero(t, e.idleMerges.Load(), "a budget pause must not waive balancing")

	// Refresh preserves identifiers even if it creates new handles.
	a, b := partOfSize(0, 10), partOfSize(1, 10)
	a.prefix, b.prefix = old[0].prefix, old[2].prefix
	require.Equal(t, 2, e.mergeFeedback.plan([]*part{a, b}, profile, 0, true))
	require.Equal(t, 1, e.mergeFeedback.plan([]*part{a, b}, mergeProfile{memory: profile.memory, frame: 1}, 0, true))

	freshA, freshB := partOfSize(3, 1), partOfSize(4, 1)
	require.Equal(t, 2, e.mergeFeedback.plan([]*part{a, freshA}, profile, 0, true), "tiny flush cannot reopen an old run")
	require.Equal(t, 1, e.mergeFeedback.plan([]*part{freshA, freshB}, profile, 0, true))
	require.Equal(t, []*part{freshA, freshB}, e.selectMergeParts([]*part{a, b, freshA, freshB}, opts, 0))
	e.mergeFeedback.prune(nil)
	require.False(t, e.mergeFeedback.backedOff(profile, 0))
}

func TestParkedMergeBudgetCountsZeroByteAttempts(t *testing.T) {
	t.Parallel()
	var feedback mergeFeedback
	live := make([]*part, 0, discardedMergeAttempts+2)
	for i := range discardedMergeAttempts + 2 {
		live = append(live, partOfSize(i, 1))
	}
	for i := range discardedMergeAttempts {
		parked := feedback.observe(live, live[i:i+2], mergeProfile{}, 0, 2, false, 0, 0)
		require.Equal(t, i == discardedMergeAttempts-1, parked)
	}
	require.Equal(t, 2, feedback.plan(live[len(live)-2:], mergeProfile{}, 0, true))
}

func TestRewriteBackoffPreservesRequiredWork(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		times []int64
		start int64
		count int
	}{
		{name: "whole expiry", times: []int64{1, 2}, start: 3},
		{name: "partial retention", times: []int64{1, 2, 3}, start: 2, count: 1},
		{name: "day normalization", times: []int64{1, day + 1}, count: 2},
		{name: "compression", times: []int64{1, 2, 3}, count: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			e := compressionEngine(t, tc.times)
			if tc.name != "compression" {
				e.cfg.MergeCompression = compress.AlgorithmNone
			}
			e.mergeFeedback.observe(e.parts, e.parts, e.mergeProfile(), 0, len(e.parts), false, discardedMergeBytesLimit, 0)
			opts := MergeOptions{Background: true, RetainFrom: tc.start}
			require.Equal(t, 1, e.MergeShapeWith(opts).Candidates)
			before := e.PartPrefixes()
			changed, err := e.MergeStep(t.Context(), opts)
			require.NoError(t, err)
			assert.True(t, changed)
			assert.NotEqual(t, before, e.PartPrefixes())
			assert.Equal(t, tc.count, e.PartCount())
		})
	}
}
