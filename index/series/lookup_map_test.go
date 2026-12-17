package series

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestLookupMapExactDescriptor(t *testing.T) {
	t.Parallel()
	m := NewLookupMap[uint64](128<<10, []byte("instance"))
	key := signal.SeriesID{Hi: 10, Lo: 20}
	exact := templateSeries(1, 0).AppendHashInput(nil)
	different := templateSeries(2, 0).AppendHashInput(nil)
	scratch := append([]byte(nil), exact...)
	require.True(t, m.Put(key, scratch, 42))
	clear(scratch)

	for _, test := range []struct {
		name string
		key  signal.SeriesID
		raw  []byte
		want bool
	}{
		{"owned exact descriptor", key, exact, true},
		{"fingerprint collision", key, different, false},
		{"separate key space", signal.SeriesID{Hi: 11, Lo: 20}, exact, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			value, ok := m.Get(test.key, test.raw)
			require.Equal(t, test.want, ok)
			if ok {
				require.EqualValues(t, 42, value)
			}
		})
	}
}

func TestLookupMapRotatesWithinBudget(t *testing.T) {
	t.Parallel()
	const budget = 64 << 10
	m := NewLookupMap[uint32](budget, []byte("instance"))
	for i := range 2048 {
		key := signal.SeriesID{Lo: uint64(i + 1)}
		raw := (signal.Series{Attributes: signal.NewAttributes(signal.KeyValue{
			Key: []byte("instance"), Value: signal.StringValue([]byte(strconv.Itoa(i))),
		})}).AppendHashInput(nil)
		for range 2 {
			if m.Put(key, raw, uint32(i)) {
				v, ok := m.Get(key, raw)
				require.True(t, ok)
				require.EqualValues(t, i, v)
			}
		}
		require.LessOrEqual(t, m.Stats().Bytes, int64(budget))
	}
	require.Positive(t, m.Stats().Evictions)
	require.Positive(t, m.Stats().Items)
}
