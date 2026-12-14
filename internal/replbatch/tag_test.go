package replbatch

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSequencer(t *testing.T) {
	t.Parallel()

	var first, second Sequencer
	require.Empty(t, first.Next(0))
	a := first.Next(9)
	b := first.Next(9)
	c := second.Next(9)
	d := first.Next(10)

	require.EqualValues(t, 1, a.Sequence)
	require.EqualValues(t, 2, b.Sequence)
	require.Equal(t, a.Stream, b.Stream)
	require.NotEqual(t, b.Stream, c.Stream)
	require.NotEqual(t, b.Stream, d.Stream)
	require.EqualValues(t, 1, d.Sequence)
	require.EqualValues(t, 10, d.Term)
}

func FuzzBatchTag(f *testing.F) {
	var s Sequencer
	f.Add("")
	f.Add("bad tag")
	f.Add(s.Next(1).Encode())
	f.Fuzz(func(t *testing.T, data string) {
		tag, err := Parse(data)
		if err != nil {
			return
		}
		if data == "" {
			require.Empty(t, tag)
			return
		}
		roundTrip, err := Parse(tag.Encode())
		require.NoError(t, err)
		require.Equal(t, tag, roundTrip)
	})
}
