package engine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestCompactSidxMixedParts(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := separateCatalogEngine(be)
	e.cfg.MetricSeriesReferences = true
	const seriesCount = 2*indexPageEntries + 1
	for generation := range 2 {
		for i := range seriesCount {
			series := benchSeries(i)
			ts := int64(generation*100 + 10)
			ok, err := e.Append(series, ts, float64(i))
			require.NoError(t, err)
			require.True(t, ok)
			if generation == 1 && i%10 == 0 {
				ok, err := e.Append(series, ts+1, 0)
				require.NoError(t, err)
				require.True(t, ok)
			}
		}
		require.NoError(t, e.Flush(ctx))
	}
	require.Len(t, e.parts, 2)
	require.False(t, e.parts[0].reader.Manifest().RequiresMetricReferences())
	require.True(t, e.parts[1].reader.Manifest().RequiresMetricReferences())
	last := e.parts[1]
	require.NotNil(t, last.index.paged.compact)
	require.NotEmpty(t, last.index.paged.fences)
	for _, i := range []int{0, 100, 1200, seriesCount - 1} {
		rows, found, err := last.index.lookup(ctx, benchSeries(i).Hash())
		require.NoError(t, err)
		require.True(t, found)
		if i%10 == 0 {
			require.Equal(t, 2, rows.end-rows.start)
		} else {
			require.Equal(t, 1, rows.end-rows.start)
		}
	}
	bytes, err := be.Read(ctx, sidxKey(last.prefix))
	require.NoError(t, err)
	require.Less(t, len(bytes), seriesCount*16)
	require.NoError(t, e.Close(ctx))

	e = separateCatalogEngine(be)
	t.Cleanup(func() { require.NoError(t, e.Close(ctx)) })
	require.NoError(t, e.LoadParts(ctx))
	checkPoints := func() {
		t.Helper()
		it, err := e.Fetch(ctx, fetch.Request{Start: 10, End: 111})
		require.NoError(t, err)
		series, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.Len(t, series, seriesCount)
		for _, batch := range series {
			i := int(batch.Values[0])
			require.Equal(t, benchSeries(i).Hash(), batch.ID)
			if i%10 == 0 {
				require.Equal(t, []int64{10, 110, 111}, batch.Timestamps)
				require.Equal(t, []float64{float64(i), float64(i), 0}, batch.Values)
			} else {
				require.Equal(t, []int64{10, 110}, batch.Timestamps)
				require.Equal(t, []float64{float64(i), float64(i)}, batch.Values)
			}
		}
	}
	checkPoints()
	e.cfg.MetricSeriesReferences = true
	require.NoError(t, e.Merge(ctx, 0))
	require.Len(t, e.parts, 1)
	require.True(t, e.parts[0].reader.Manifest().RequiresMetricReferences())
	checkPoints()
}

func TestCompactSidxHeader(t *testing.T) {
	t.Parallel()
	binding := compactSidxBinding{root: "metrics/s-run"}
	binding.Digest[0], binding.First, binding.Count = 1, 2, 1
	raw := appendCompactSidxHeader(nil, 1, 1, []compactSidxBinding{binding})
	raw = binary.BigEndian.AppendUint64(raw, uint64(binding.First))
	raw = binary.BigEndian.AppendUint32(raw, crc32.Checksum(raw, sidxCRC))
	entries, n, got, err := readCompactSidx(raw, "metrics/part", 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []compactSidxBinding{binding}, got)
	require.Equal(t, bucketindex.MetricSeriesRef(2), bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(entries)))
	for i := range raw {
		_, _, _, err := readCompactSidx(raw[:i], "metrics/part", 1)
		require.ErrorIs(t, err, errSidxCorrupt)
	}
	entries, _, _, err = readCompactSidx(raw, "other/part", 1)
	require.ErrorIs(t, err, errSidxCorrupt)
	require.Nil(t, entries)
}

func TestCompactSidxPinsRetiredDictionaryOnReopen(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := separateCatalogEngine(be)
	e.cfg.MetricSeriesReferences = true
	for generation, first := range []int{0, 256, 0} {
		for i := range 256 {
			ok, err := e.Append(benchSeries(first+i), int64(generation+1)*100, 1)
			require.NoError(t, err)
			require.True(t, ok)
		}
		require.NoError(t, e.Flush(ctx))
	}
	last := e.parts[len(e.parts)-1]
	require.True(t, last.reader.Manifest().RequiresMetricReferences())
	root := last.index.paged.compact[0].binding.root
	changed, err := e.MergeSeriesStep(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.seriesRetired, 2)
	require.NoError(t, e.Close(ctx))

	reopened := separateCatalogEngine(be)
	require.NoError(t, reopened.LoadParts(ctx))
	require.Equal(t, root, reopened.parts[len(reopened.parts)-1].index.paged.compact[0].binding.root)
	require.NoError(t, reopened.Close(ctx))
	manifest, err := be.Read(ctx, root+"/manifest")
	require.NoError(t, err)
	require.NoError(t, be.Delete(ctx, root+"/manifest"))
	broken := separateCatalogEngine(be)
	require.ErrorIs(t, broken.LoadParts(ctx), errSharedSeriesReference)
	repaired := separateCatalogEngine(be)
	called := 0
	repaired.cfg.RepairSeriesRoot = func(ctx context.Context, binding bucketindex.SeriesRoot) error {
		require.Equal(t, root, binding.Prefix)
		called++
		return be.Write(ctx, root+"/manifest", manifest)
	}
	require.NoError(t, repaired.LoadParts(ctx))
	require.Equal(t, 1, called)
	require.NoError(t, repaired.Close(ctx))
}

func TestCompactSidxMultipleDictionaries(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := separateCatalogEngine(be)
	e.cfg.MetricSeriesReferences = true
	const n = 2*indexPageEntries + 32
	for _, step := range []struct {
		start, end int
		ts         int64
	}{
		{0, n / 2, 100},
		{n / 2, n, 100},
		{0, n, 200},
	} {
		for i := step.start; i < step.end; i++ {
			ok, err := e.Append(benchSeries(i), step.ts, float64(i))
			require.NoError(t, err)
			require.True(t, ok)
		}
		require.NoError(t, e.Flush(ctx))
	}
	require.Len(t, e.parts, 3)
	last := e.parts[2]
	require.True(t, last.reader.Manifest().RequiresMultipleMetricDictionaries())
	require.Len(t, last.index.paged.compact, 2)
	require.NoError(t, e.Close(ctx))

	reopened := separateCatalogEngine(be)
	require.NoError(t, reopened.LoadParts(ctx))
	last = reopened.parts[2]
	for _, i := range []int{0, 37, n / 2, n - 1} {
		rr, found, err := last.index.lookup(ctx, benchSeries(i).Hash())
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, 1, rr.end-rr.start)
	}
	i := n/2 + 1
	plan, err := reopened.planDiskQuery(ctx, fetch.Request{Start: 100, End: 200, Matchers: []fetch.Matcher{
		{Name: []byte("instance"), Match: func(v signal.Value) bool { return string(v.Str()) == strconv.Itoa(i) }},
	}}, true, false, false)
	require.NoError(t, err)
	id := benchSeries(i).Hash()
	hint, ok := plan.compactHints[id]
	require.True(t, ok)
	require.NotZero(t, hint.digest)
	rows, found, err := plan.lookupRange(ctx, last, id)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 1, rows.end-rows.start)
	plan.releaseParts()
	reopened.cfg.MetricSeriesReferences = true
	require.NoError(t, reopened.Merge(ctx, 0))
	require.Len(t, reopened.parts, 1)
	require.True(t, reopened.parts[0].reader.Manifest().RequiresMultipleMetricDictionaries())
	it, err := reopened.Fetch(ctx, fetch.Request{Start: 100, End: 200})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, n)
	for _, batch := range batches {
		require.Equal(t, []int64{100, 200}, batch.Timestamps)
	}
	require.NoError(t, reopened.Close(ctx))
}

func FuzzCompactSidxHeader(f *testing.F) {
	binding := compactSidxBinding{root: "metrics/s-run"}
	binding.Digest[0], binding.First, binding.Count = 1, 2, 1
	raw := appendCompactSidxHeader(nil, 1, 1, []compactSidxBinding{binding})
	raw = binary.BigEndian.AppendUint64(raw, uint64(binding.First))
	raw = binary.BigEndian.AppendUint32(raw, crc32.Checksum(raw, sidxCRC))
	f.Add(raw[:len(raw)-4])
	second := binding
	second.root, second.First = "metrics/s-next", 3
	raw = appendCompactSidxHeader(nil, 1, 1, []compactSidxBinding{binding, second})
	raw = binary.BigEndian.AppendUint64(raw, uint64(second.First))
	f.Add(raw)
	f.Fuzz(func(_ *testing.T, data []byte) {
		raw := binary.BigEndian.AppendUint32(append([]byte(nil), data...), crc32.Checksum(data, sidxCRC))
		_, _, _, _ = readCompactSidx(raw, "metrics/part", 1)
	})
}
