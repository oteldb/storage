package seriesindex

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestMetricRegistrationReplaysCollisionsAfterCompaction(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be := backend.Memory()
	first := signal.Series{Scope: signal.Scope{Name: []byte("first")}}
	second := signal.Series{Scope: signal.Scope{Name: []byte("second")}}
	aRaw, bRaw := first.AppendHashInput(nil), second.AppendHashInput(nil)
	fingerprint := signal.MetricFingerprint(aRaw)
	fp := func([]byte) signal.MetricSeriesID { return fingerprint }
	before, err := NewMetricRegistration(0, nil)
	require.NoError(t, err)
	a, _, err := before.resolve(fingerprint, aRaw)
	require.NoError(t, err)
	b, _, err := before.resolve(fingerprint, bRaw)
	require.NoError(t, err)
	require.NotEqual(t, a, b)

	var journal bytes.Buffer
	writer := wal.NewWriter(&journal)
	require.NoError(t, writer.WriteMetricRegistration(a, first))
	require.NoError(t, writer.WriteMetricRegistration(b, second))
	require.NoError(t, writer.WriteMetricSamples(a, []int64{100}, []float64{1}, nil))
	require.NoError(t, writer.WriteMetricSamples(b, []int64{100}, []float64{2}, nil))

	replay := func(reg *MetricRegistration) {
		t.Helper()
		values := make(map[signal.MetricSeriesID]float64)
		require.NoError(t, wal.Replay(journal.Bytes(), wal.Handlers{
			OnMetricRegistration: func(id signal.MetricSeriesID, s signal.Series) error {
				return reg.restore(id, fingerprint, s.AppendHashInput(nil))
			},
			OnMetricSamples: func(id signal.MetricSeriesID, ts []int64, samples, _ []float64) error {
				_, found, err := reg.Descriptor(id)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, []int64{100}, ts)
				values[id] = samples[0]
				return nil
			},
		}))
		require.Equal(t, map[signal.MetricSeriesID]float64{a: 1, b: 2}, values)
	}

	recovered, err := NewMetricRegistration(0, nil)
	require.NoError(t, err)
	replay(recovered)
	require.Equal(t, before.AppendIdentities(nil), recovered.AppendIdentities(nil))
	var compact bytes.Buffer
	require.NoError(t, writeMetricDictionary(&compact, recovered.AppendIdentities(nil), fp))
	require.NoError(t, be.Write(ctx, "compacted", compact.Bytes()))
	reopened, err := OpenMetricDictionary(ctx, be, "compacted")
	require.NoError(t, err)
	after, err := NewMetricRegistration(recovered.CollisionHighWater(), []*MetricDictionaryReader{reopened.Reader(ctx)})
	require.NoError(t, err)
	replay(after)
	require.Empty(t, after.AppendIdentities(nil))
	require.ErrorIs(t, after.restore(b, fingerprint, aRaw), ErrCorrupt)
}
