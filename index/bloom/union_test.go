package bloom

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnionPreservesMembershipAndLegacyReads(t *testing.T) {
	t.Parallel()
	a, b := New(100, 0.01), New(200, 0.03)
	a.Add([]byte("source-a"))
	b.Add([]byte("source-b"))

	combined := Union([]*Filter{a, b})
	require.NotNil(t, combined)
	wire := combined.Encode(nil)
	decoded, n, err := Decode(wire)
	require.NoError(t, err)
	require.Len(t, decoded.union, 2)
	assert.Equal(t, len(wire), n)
	assert.Equal(t, a.SizeBytes()+b.SizeBytes(), decoded.SizeBytes())
	assert.True(t, decoded.Test([]byte("source-a")))
	assert.True(t, decoded.Test([]byte("source-b")))
	assert.False(t, decoded.Test([]byte("absent")))

	legacy, n, err := decodeSingle(wire)
	require.NoError(t, err)
	assert.Less(t, n, len(wire))
	assert.True(t, legacy.Test([]byte("source-a")))
	assert.True(t, legacy.Test([]byte("source-b")))

	wire[len(wire)-1] ^= 1
	_, _, err = Decode(wire)
	require.Error(t, err)
}

func TestUnionIsBounded(t *testing.T) {
	t.Parallel()
	f := New(20, 0.01)
	two := Union([]*Filter{f, f})
	four := Union([]*Filter{two, two})
	require.NotNil(t, four)
	assert.Len(t, four.union, 4)
	assert.Nil(t, Union([]*Filter{four, f}))
	assert.Nil(t, Union([]*Filter{f, nil}))
}
