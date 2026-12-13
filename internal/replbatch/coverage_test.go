package replbatch

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCoverageRoundTrip(t *testing.T) {
	t.Parallel()

	var s Sequencer
	first, last := s.Next(9), s.Next(9)
	c := Coverage{
		Span:  (Span{}).Include(first).Include(last),
		Parts: []Part{{Prefix: "tenant/metric/p", Digest: [32]byte{42}}},
	}
	data, err := c.Marshal()
	require.NoError(t, err)
	got, err := DecodeCoverage(data)
	require.NoError(t, err)
	require.Equal(t, c, got)
	data[1] ^= 1
	_, err = DecodeCoverage(data)
	require.Error(t, err)
}

func FuzzDecodeCoverage(f *testing.F) {
	var s Sequencer
	c := Coverage{Span: (Span{}).Include(s.Next(1)), Parts: []Part{{Prefix: "tenant/metric/p"}}}
	data, err := c.Marshal()
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		proof, err := DecodeCoverage(data)
		if err != nil {
			return
		}
		encoded, err := proof.Marshal()
		require.NoError(t, err)
		roundTrip, err := DecodeCoverage(encoded)
		require.NoError(t, err)
		require.Equal(t, proof, roundTrip)
	})
}
