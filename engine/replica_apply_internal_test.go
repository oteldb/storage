package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/wal"
)

func TestReplicaApplyRejectsSamplesWithoutDescriptor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		extraSize int
	}{
		{name: "prepared"},
		{name: "large batch fallback", extraSize: maxPreparedFrameBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := New(Config{DiskSeries: true})
			known, fresh, missing := benchSeries(1), benchSeries(2), benchSeries(3)
			require.NoError(t, e.ApplyReplicated(primaryPayload(t, seriesRun(known, []int64{10}, []float64{1}))))

			payload := primaryPayload(t, seriesRun(fresh, []int64{11}, []float64{2}), func(w *wal.Writer) error {
				if tc.extraSize != 0 {
					if err := w.WriteSide(make([]byte, tc.extraSize)); err != nil {
						return err
					}
				}
				return w.WriteSamples(missing.Hash(), []int64{12}, []float64{3})
			})
			require.ErrorIs(t, e.ApplyReplicated(payload), wal.ErrCorrupt)
			require.Equal(t, 1, e.HeadSampleCount())
			require.False(t, e.head.series.Has(fresh.Hash()))

			payload = primaryPayload(t, func(w *wal.Writer) error {
				return w.WriteSamplesSF(known.Hash(), []int64{13}, []float64{4}, []float64{2.5})
			})
			require.NoError(t, e.ApplyReplicated(payload))
			buf := e.head.samples[known.Hash()]
			require.Equal(t, []int64{10, 13}, buf.ts)
			require.Equal(t, []float64{1, 4}, buf.values)
			require.Equal(t, []float64{1, 2.5}, buf.weights())
		})
	}
}
