package seriesindex

import (
	"bytes"
	"cmp"
	"io"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

func TestMetricRegistrationSurvivesReopenAndCompaction(t *testing.T) {
	t.Parallel()

	be := backend.Memory()
	const fingerprint signal.MetricSeriesID = 42
	fp := func([]byte) signal.MetricSeriesID { return fingerprint }
	open := func(key string, entries []MetricIdentity) *MetricDictionaryReader {
		t.Helper()
		var data bytes.Buffer
		require.NoError(t, writeMetricDictionary(&data, entries, fp))
		require.NoError(t, be.Write(t.Context(), key, data.Bytes()))
		_, err := OpenTable(t.Context(), be, key)
		require.ErrorIs(t, err, ErrUnsupportedVersion)
		d, err := OpenMetricDictionary(t.Context(), be, key)
		require.NoError(t, err)
		return d.Reader(t.Context())
	}

	first, err := NewMetricRegistration(0, nil)
	require.NoError(t, err)
	a, fresh, err := first.resolve(fingerprint, []byte("first identity"))
	require.NoError(t, err)
	require.True(t, fresh)
	require.Equal(t, fingerprint, a)
	older := open("older", first.AppendIdentities(nil))

	next, err := NewMetricRegistration(first.CollisionHighWater(), []*MetricDictionaryReader{older})
	require.NoError(t, err)
	b, fresh, err := next.resolve(fingerprint, []byte("second identity"))
	require.NoError(t, err)
	require.True(t, fresh)
	require.Equal(t, signal.MetricCollisionBit, b)
	for id, descriptor := range map[signal.MetricSeriesID]string{a: "first identity", b: "second identity"} {
		got, fresh, err := next.resolve(fingerprint, []byte(descriptor))
		require.NoError(t, err)
		require.False(t, fresh)
		require.Equal(t, id, got)
	}
	newer := open("newer", next.AppendIdentities(nil))

	var merged []MetricIdentity
	for _, reader := range []*MetricDictionaryReader{older, newer} {
		require.NoError(t, reader.Visit(func(entry MetricIdentity) error {
			merged = append(merged, MetricIdentity{ID: entry.ID, Descriptor: bytes.Clone(entry.Descriptor)})
			return nil
		}))
	}
	slices.SortFunc(merged, func(a, b MetricIdentity) int { return cmp.Compare(a.ID, b.ID) })
	reopened := open("merged", merged)
	after, err := NewMetricRegistration(next.CollisionHighWater(), []*MetricDictionaryReader{reopened})
	require.NoError(t, err)
	for _, entry := range merged {
		got, fresh, err := after.resolve(fingerprint, entry.Descriptor)
		require.NoError(t, err)
		require.False(t, fresh)
		require.Equal(t, entry.ID, got)
	}
	c, fresh, err := after.resolve(fingerprint, []byte("third identity"))
	require.NoError(t, err)
	require.True(t, fresh)
	require.Equal(t, b+1, c)
	require.Equal(t, c, after.CollisionHighWater())
}

func TestMetricRegistrationCollisionExhaustion(t *testing.T) {
	t.Parallel()

	_, err := NewMetricRegistration(1, nil)
	require.Error(t, err)
	reg, err := NewMetricRegistration(math.MaxUint64, nil)
	require.NoError(t, err)
	_, _, err = reg.Resolve(nil)
	require.Error(t, err)
	_, fresh, err := reg.resolve(1, []byte("primary"))
	require.NoError(t, err)
	require.True(t, fresh)
	_, fresh, err = reg.resolve(1, []byte("collision"))
	require.ErrorContains(t, err, "exhausted")
	require.False(t, fresh)
	require.Len(t, reg.AppendIdentities(nil), 1)
}

func TestMetricDictionaryRejectsImpossibleBindings(t *testing.T) {
	t.Parallel()

	for _, entries := range [][]MetricIdentity{
		{{ID: 0, Descriptor: []byte("zero")}},
		{{ID: 3, Descriptor: []byte("wrong fingerprint")}},
		{{ID: signal.MetricCollisionBit}},
	} {
		require.Error(t, WriteMetricDictionary(io.Discard, entries))
	}
}

func FuzzMetricDictionary(f *testing.F) {
	f.Add([]byte("metric descriptor"))
	f.Fuzz(func(t *testing.T, descriptor []byte) {
		if len(descriptor) == 0 || len(descriptor) > 64<<10 {
			return
		}
		ctx := t.Context()
		id := signal.MetricFingerprint(descriptor)
		be := backend.Memory()
		var buf bytes.Buffer
		require.NoError(t, WriteMetricDictionary(&buf, []MetricIdentity{{ID: id, Descriptor: descriptor}}))
		require.NoError(t, be.Write(ctx, "run", buf.Bytes()))
		dict, err := OpenMetricDictionary(ctx, be, "run")
		require.NoError(t, err)
		r := dict.Reader(ctx)
		got, found, err := r.Lookup(descriptor)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, id, got)
		raw, found, err := r.Descriptor(id)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, descriptor, raw)
	})
}
