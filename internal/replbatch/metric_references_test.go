package replbatch

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func testMetricReferences() MetricReferences {
	return MetricReferences{
		Root: "tenant/metrics/s-root", Digest: [32]byte{1}, First: 1 << 40, Count: 50, Frames: []byte{7},
	}
}

func TestMetricReferencesEnvelope(t *testing.T) {
	t.Parallel()

	want := testMetricReferences()
	raw := want.AppendBinary(nil)
	got, err := DecodeMetricReferences(raw)
	require.NoError(t, err)
	require.Equal(t, want, got)
	for i := range raw {
		_, err := DecodeMetricReferences(raw[:i])
		require.Error(t, err)
	}
}

func FuzzMetricReferencesEnvelope(f *testing.F) {
	f.Add(testMetricReferences().AppendBinary(nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := DecodeMetricReferences(data)
		if err == nil {
			roundTrip, err := DecodeMetricReferences(decoded.AppendBinary(nil))
			require.NoError(t, err)
			require.Equal(t, decoded, roundTrip)
		}
	})
}
