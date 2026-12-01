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
