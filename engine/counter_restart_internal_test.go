package engine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestCounterRestartAdmission(t *testing.T) {
	t.Parallel()
	for _, logged := range []bool{false, true} {
		t.Run(fmt.Sprintf("WAL=%v", logged), func(t *testing.T) {
			t.Parallel()
			e := New(Config{})
			if logged {
				e, _ = newFaultWALEngine(t, 0)
			}
			s := stagedTestSeries("counter")
			write := func(ts, start int64, value float64, limit int64) AppendResult {
				t.Helper()
				res, err := e.AppendBatch([]signal.SeriesID{s.Hash()}, []int64{ts}, []float64{value}, nil,
					func(int) signal.Series { return s }, AppendLimits{CounterStarts: []int64{start}, MaxInFlightBytes: limit})
				require.NoError(t, err)
				return res
			}
			require.Equal(t, AppendResult{Accepted: 1}, write(10, 5, 5, 0), "the first observation adds no zero")
			require.Equal(t, AppendResult{RejectedBytes: 1}, write(30, 20, 5, 2*SampleBytes))
			require.Equal(t, []int64{10}, headTS(e.head, s), "the pair is admitted together")
			require.Equal(t, AppendResult{Accepted: 1}, write(30, 20, 5, 3*SampleBytes))
			require.Equal(t, AppendResult{Accepted: 1}, write(40, 20, 6, 0), "later observations share the start")
			require.Equal(t, AppendResult{Accepted: 1}, write(50, 50, 7, 0), "an unknown start adds no zero")
			require.Equal(t, []int64{10, 20, 30, 40, 50}, headTS(e.head, s))
			require.Equal(t, []float64{5, 0, 5, 6, 7}, e.head.samples[s.Hash()].values)
		})
	}
}

func TestApplyPrimaryCounterRestart(t *testing.T) {
	t.Parallel()
	primary, fsys := newFaultWALEngine(t, 0)
	replica := New(Config{})
	s := stagedTestSeries("counter")
	id := s.Hash()
	first, result, err := primary.ApplyPrimary(primaryPayload(t, seriesRun(s, []int64{10}, []float64{5})), AppendLimits{})
	require.NoError(t, err)
	require.Equal(t, AppendResult{Accepted: 1}, result)
	require.NoError(t, replica.ApplyReplicated(first))

	payload := primaryPayload(t, func(w *wal.Writer) error {
		return w.WriteCounterStart(id, 20, 30)
	}, seriesRun(s, []int64{30}, []float64{5}))
	next, result, err := primary.ApplyPrimary(payload, AppendLimits{})
	require.NoError(t, err)
	require.Equal(t, AppendResult{Accepted: 1}, result)
	require.NoError(t, replica.ApplyReplicated(next))
	for _, h := range []*head{primary.head, replica.head, replayedHead(t, fsys)} {
		require.Equal(t, []int64{10, 20, 30}, headTS(h, s))
		require.Equal(t, []float64{5, 0, 5}, h.samples[id].values)
	}
}
