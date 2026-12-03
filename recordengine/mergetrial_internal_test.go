package recordengine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
)

func TestRecordMergeTrialStopsBeforeFinalizing(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := wideDictEngine(t, be, Config{MergeMemoryBytes: -1}, 2, 4, 8<<10, 1)
	e.mergeFrameBytes = 4 << 10
	t.Cleanup(func() { require.NoError(t, e.Close(t.Context())) })
	src := e.parts
	rows := partRows(src)
	require.True(t, e.requiresReduction(src, minInt64))
	contents, err := be.List(t.Context(), e.cfg.Prefix+"/")
	require.NoError(t, err)

	trial := &recordMergeTrial{maxOutputs: 1}
	out, abandoned, err := e.compact(t.Context(), src, minInt64, 1, nil, trial)
	require.ErrorIs(t, err, errMergeNoGain)
	require.Empty(t, out)
	require.Empty(t, abandoned, "the first output never reached its manifest")
	require.True(t, trial.diskLimited)
	require.Positive(t, trial.discarded)
	require.Less(t, trial.rowsPerOutput, rows)
	after, err := be.List(t.Context(), e.cfg.Prefix+"/")
	require.NoError(t, err)
	require.ElementsMatch(t, contents, after, "abort cleans the staged files")

	trial = &recordMergeTrial{maxOutputs: 1}
	out, abandoned, err = e.compact(t.Context(), src, minInt64, 0, nil, trial)
	require.NoError(t, err)
	require.Empty(t, abandoned)
	require.Len(t, out, 1)
	require.Equal(t, rows, partRows(out))
	for _, p := range out {
		p.closeReaders()
	}
	e.discardOutputs(t.Context(), out)
}

func TestRecordMergeTrialCanSealAtEOF(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := wideDictEngine(t, be, Config{MergeMemoryBytes: -1}, 2, 1, 4<<10, 1)
	e.mergeFrameBytes = 4 << 10
	e.mergeGranule = 8 << 10
	t.Cleanup(func() { require.NoError(t, e.Close(t.Context())) })

	trial := &recordMergeTrial{maxOutputs: 1}
	out, abandoned, err := e.compact(t.Context(), e.parts, minInt64, 1, nil, trial)
	require.NoError(t, err)
	require.Empty(t, abandoned)
	require.Len(t, out, 1)
	require.True(t, out[0].mergeDiskSealed)
	require.Equal(t, partRows(e.parts), partRows(out))
	for _, p := range out {
		p.closeReaders()
	}
	e.discardOutputs(t.Context(), out)
}

func TestMixedMergeLeavesColdInputOnNoReduction(t *testing.T) {
	t.Parallel()
	e := compressionEngine(t, []int64{1, 2}, []int64{3, 4})
	raw, other := e.parts[0], e.parts[1]
	ctx := t.Context()
	// Compress just one input to create a balanced mixed run.
	e.mergeCap = raw.sizeBytes()
	require.NoError(t, e.Merge(ctx, 0))
	require.Len(t, e.parts, 2)
	cold := e.parts[1]
	require.False(t, e.compressionForces(cold))
	require.True(t, e.compressionForces(other))
	e.mergeCap = 1 << 30
	selected := e.selectMergeParts(e.parts, MergeOptions{Background: true}, e.mergeCap)
	require.Len(t, selected, 2)
	require.True(t, e.requiresReduction(selected, minInt64))
	require.False(t, e.requiresReduction([]*part{other}, minInt64))

	// Simulate a mixed plan that exhausted its output allowance. The exact rejected
	// group must not starve the mandatory compression-only input.
	e.mergeFeedback.observe(e.parts, selected, e.mergeProfile(), e.mergeCap, 2, false, 0, 0)
	selected = e.selectMergeParts(e.parts, MergeOptions{Background: true}, e.mergeCap)
	require.Equal(t, []*part{other}, selected)
	rows := mergedRows(t, e.parts)
	require.NoError(t, e.MergeWith(ctx, MergeOptions{Background: true}))
	require.Contains(t, e.PartPrefixes(), cold.prefix)
	require.Equal(t, rows, mergedRows(t, e.parts))
}
