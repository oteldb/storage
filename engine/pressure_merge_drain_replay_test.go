package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/obs/obstest"
	"github.com/oteldb/storage/query/fetch"
)

type pressureDrainFile struct {
	*backendfile.File
}

func (pressureDrainFile) FreeSpace(context.Context) (int64, error) {
	// Let the configured merge ceiling determine the cap on every runner.
	return 4 << 30, nil
}

// pressureDrainReplay builds real parts with a synthetic size distribution. The newest part can
// contain a later value at the same series and timestamp and must participate in an older rewrite.
func pressureDrainReplay(tb testing.TB, admission func(context.Context, int64, bool) (func(), bool, error)) *Engine {
	tb.Helper()
	files, err := backendfile.New(tb.TempDir())
	require.NoError(tb, err)
	e := newCanonicalTestEngine(Config{
		Backend: pressureDrainFile{File: files}, Prefix: "pressure-drain",
		DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true,
		AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 2 << 30, HeadRotationBytes: 384 << 20,
		MergeMemoryBytes: 1 << 30, MergeCeilingBytes: 2 << 30,
		MergeAdmission: admission,
		FlushAdmission: func(context.Context, int64) (func(), error) { return func() {}, nil },
	})
	tb.Cleanup(func() { require.NoError(tb, e.Close(context.WithoutCancel(tb.Context()))) })
	s := benchSeries(0)
	for i := range maxMergeParts + 1 {
		accepted, err := e.Append(s, 100, float64(i))
		require.NoError(tb, err)
		require.True(tb, accepted)
		require.NoError(tb, e.Flush(tb.Context()))
	}
	require.Len(tb, e.parts, maxMergeParts+1)
	require.Empty(tb, e.pressureGenerations)
	for _, p := range e.parts[:maxMergeParts] {
		p.diskBytes = 16 << 20
	}
	e.parts[maxMergeParts].diskBytes = 768 << 20
	return e
}

func TestPressureMergeDrainReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		ceiling   int64
		wantMerge bool
	}{
		{name: "size waiver unlocks progress", ceiling: 2 << 30, wantMerge: true},
		{name: "sealed blocker stays protected", ceiling: 512 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var admissions int
			e := pressureDrainReplay(t, func(context.Context, int64, bool) (func(), bool, error) {
				admissions++
				return func() {}, true, nil
			})
			e.cfg.MergeCeilingBytes = tc.ceiling
			monitor, metrics := obstest.New(t)
			e.cfg.Obs = monitor
			opts := MergeOptions{Background: true}
			for round := range mergeIdleRounds {
				changed, retry, err := e.MergeSampleBatch(t.Context(), opts)
				require.NoError(t, err)
				require.Equal(t, tc.wantMerge, retry)
				require.False(t, changed)
				require.Zero(t, admissions, "precedence must be checked before memory admission")
				wantIdle := int64(0)
				if tc.wantMerge {
					wantIdle = int64(round + 1)
				}
				require.Equal(t, wantIdle, e.idleMerges.Load())
			}
			require.EqualValues(t, mergeIdleRounds, metrics.Counter("storage.merge.order_deferred"))
			changed, err := e.MergeSamplesStep(t.Context(), opts)
			require.NoError(t, err)
			require.Equal(t, tc.wantMerge, changed)
			if tc.wantMerge {
				require.Equal(t, 1, admissions)
				require.Less(t, e.PartCount(), maxMergeParts+1)
				require.Zero(t, e.idleMerges.Load())
			} else {
				require.Zero(t, admissions)
				require.Equal(t, maxMergeParts+1, e.PartCount())
			}
			require.NoError(t, e.LoadParts(t.Context()))
			it, err := e.Fetch(t.Context(), fetch.Request{Start: 100, End: 100})
			require.NoError(t, err)
			batches, err := fetch.Drain(t.Context(), it)
			require.NoError(t, err)
			require.Len(t, batches, 1)
			require.Equal(t, []float64{maxMergeParts}, batches[0].Values)
		})
	}
}
