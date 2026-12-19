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
		Span:    Span{Term: first.Term, Stream: first.Stream, First: first.Sequence, Last: last.Sequence},
		Parts:   []Part{{Prefix: "tenant/metric/p", Digest: [32]byte{42}}},
		Batches: [][32]byte{{1}, {2}},
	}
	data, err := c.Marshal()
	require.NoError(t, err)
	got, err := DecodeCoverage(data)
	require.NoError(t, err)
	require.Equal(t, c, got)
	require.True(t, got.Proves(last, [32]byte{2}))
	require.False(t, got.Proves(last, [32]byte{1}))
	require.False(t, got.Proves(s.Next(9), [32]byte{2}))
	var other Sequencer
	require.False(t, got.Proves(other.Next(9), [32]byte{1}))
	gap := c
	gap.Span.Last++
	_, err = gap.Marshal()
	require.Error(t, err)
	data[1] ^= 1
	_, err = DecodeCoverage(data)
	require.Error(t, err)
}

func FuzzDecodeCoverage(f *testing.F) {
	var s Sequencer
	tag := s.Next(1)
	c := Coverage{
		Span:    Span{Term: tag.Term, Stream: tag.Stream, First: tag.Sequence, Last: tag.Sequence},
		Parts:   []Part{{Prefix: "tenant/metric/p"}},
		Batches: [][32]byte{{1}},
	}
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
