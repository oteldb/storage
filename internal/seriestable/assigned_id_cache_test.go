package seriestable

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/signal"
)

func assignedIDFixture(n int) []seriesindex.MetricIdentity {
	data := make([]seriesindex.MetricIdentity, 0, n)
	for i := range n {
		s := signal.Series{Attributes: signal.NewAttributes(
			signal.KeyValue{Key: []byte("__name__"), Value: signal.StringValue([]byte("node_cpu_seconds_total"))},
			signal.KeyValue{Key: []byte("instance"), Value: signal.StringValue(strconv.AppendInt(nil, int64(i), 10))},
		)}
		raw := s.AppendHashInput(nil)
		data = append(data, seriesindex.MetricIdentity{ID: signal.MetricFingerprint(raw), Descriptor: raw})
	}
	slices.SortFunc(data, func(a, b seriesindex.MetricIdentity) int { return cmp.Compare(a.ID, b.ID) })
	return data
}

func assignedBloomPositives(r *Run, entries []seriesindex.MetricIdentity, count int) []signal.SeriesID {
	random := rand.New(rand.NewPCG(19, 42))
	ids := make([]signal.SeriesID, 0, count)
	for len(ids) < count {
		id := signal.MetricSeriesID(random.Uint64()) & (signal.MetricCollisionBit - 1)
		if id == 0 || !r.idFilter.mayContain(uint64(id)) {
			continue
		}
		_, found := slices.BinarySearchFunc(entries, id, func(a seriesindex.MetricIdentity, b signal.MetricSeriesID) int {
			return cmp.Compare(a.ID, b)
		})
		if !found {
			ids = append(ids, signal.SeriesID{Lo: uint64(id)})
		}
	}
	return ids
}

func TestAssignedIDCache(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := backendtest.NewByteCounter(backend.Memory())
	cache := NewIDCache(1 << 20)
	base := cache.SizeBytes()
	entries := assignedIDFixture(512)
	alias := seriesindex.MetricIdentity{ID: signal.MetricCollisionBit, Descriptor: descriptors(1)[0].AppendHashInput(nil)}
	entries = append(entries, alias)
	run, err := WriteAssigned(ctx, be, "assigned", entries, cache)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, run.Close()) })
	require.NotNil(t, run.idFilter)
	reader, err := run.NewReader(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	require.Len(t, reader.ids.assigned, len(entries))
	absent := assignedBloomPositives(run, entries, 1)[0]
	present := signal.SeriesID{Lo: uint64(entries[30].ID)}
	be.Reset()
	found, err := reader.HasID(present)
	require.NoError(t, err)
	require.True(t, found)
	found, err = reader.HasID(absent)
	require.NoError(t, err)
	require.False(t, found)
	found, err = reader.HasID(signal.SeriesID{Lo: uint64(alias.ID)})
	require.NoError(t, err)
	require.True(t, found)
	require.Zero(t, be.Reads())
	require.Nil(t, reader.metric, "ID-only lookups leave the descriptor cursors unopened")

	raw, err := reader.LookupOrdinal(present, 30)
	require.NoError(t, err)
	require.Equal(t, entries[30].Descriptor, raw)
	_, err = reader.LookupOrdinal(present, 31)
	require.ErrorIs(t, err, ErrCorrupt)

	it, err := run.Iterate(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, it.Close()) })
	require.NoError(t, reader.Close())
	require.NoError(t, run.Close())
	require.True(t, retainedForTest(cache, run), "the iterator pins cached ordinals after the run is retired")
	for i, entry := range entries {
		require.True(t, it.Next())
		require.EqualValues(t, i, it.Ordinal())
		require.Equal(t, uint64(entry.ID), it.ID().Lo)
		require.Equal(t, entry.Descriptor, it.Raw())
	}
	require.False(t, it.Next())
	require.NoError(t, it.Err())
	require.NoError(t, it.Close())
	require.Equal(t, base, cache.SizeBytes(), "closing the last pin releases both the radix directory and IDs")
}

func BenchmarkAssignedIDColumn(b *testing.B) {
	const n = 64 << 10
	ctx := b.Context()
	f, err := backendfile.New(b.TempDir())
	require.NoError(b, err)
	entries := assignedIDFixture(n)
	saved, err := WriteAssigned(ctx, f, "assigned", entries, nil)
	require.NoError(b, err)
	digest := saved.Digest()
	require.NoError(b, saved.Close())
	for _, op := range []string{"membership-hit", "bloom-positive-miss", "descriptor-at-ordinal", "descriptor-hit"} {
		for _, retained := range []bool{false, true} {
			b.Run(op+"/ids="+strconv.FormatBool(retained), func(b *testing.B) {
				counter := backendtest.NewByteCounter(f)
				cache := NewIDCache(4 << 20)
				r, err := OpenWithIDCache(b.Context(), backend.Cached(counter, 32<<20), "assigned", cache, digest)
				require.NoError(b, err)
				defer func() { require.NoError(b, r.Close()) }()
				misses := assignedBloomPositives(r, entries, 1024)
				require.True(b, retainedForTest(cache, r))
				if !retained {
					cache.remove(r)
				}
				reader, err := r.NewReader(b.Context())
				require.NoError(b, err)
				defer func() { require.NoError(b, reader.Close()) }()
				counter.Reset()
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					ref := (i * 104729) & (n - 1)
					id := signal.SeriesID{Lo: uint64(entries[ref].ID)}
					switch op {
					case "membership-hit":
						found, err := reader.HasID(id)
						if err != nil || !found {
							b.Fatalf("membership hit: %t, %v", found, err)
						}
					case "bloom-positive-miss":
						found, err := reader.HasID(misses[i%len(misses)])
						if err != nil || found {
							b.Fatalf("membership miss: %t, %v", found, err)
						}
					case "descriptor-at-ordinal":
						raw, err := reader.LookupOrdinal(id, uint32(ref))
						if err != nil || len(raw) == 0 {
							b.Fatalf("descriptor ordinal %d: %v", ref, err)
						}
					case "descriptor-hit":
						raw, found, err := reader.LookupRaw(id)
						if err != nil || !found || len(raw) == 0 {
							b.Fatalf("descriptor hit: %t, %v", found, err)
						}
					}
					i++
				}
				b.ReportMetric(float64(counter.Bytes())/float64(b.N), "backend-B/op")
				b.ReportMetric(float64(counter.Reads())/float64(b.N), "backend-reads/op")
			})
		}
	}
}
