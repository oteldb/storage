package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestDiskSeriesFacadeFlushReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *Storage {
		t.Helper()
		be, err := file.New(dir)
		require.NoError(t, err)
		s, err := Open(ctx, Options{MetricResidentHeadBytes: 1 << 20, FlushInterval: -1}, WithBackend(be))
		require.NoError(t, err)
		return s
	}
	s := open()
	for _, name := range []string{"one", "two"} {
		acc, err := s.WriteMetrics(ctx, gaugeBatch("api", name, []int64{100, 200}, []float64{1, 2}))
		require.NoError(t, err)
		require.EqualValues(t, 2, acc.Accepted)
	}
	eng, err := s.engineFor("default")
	require.NoError(t, err)
	require.NoError(t, eng.Flush(ctx))
	check := func(s *Storage) {
		t.Helper()
		stats, found := findSignal(mustTenant(t, s.Inspect(), "default"), signal.Metric)
		require.True(t, found)
		require.EqualValues(t, 2, stats.Series)
		require.True(t, stats.SeriesComplete)
		require.Zero(t, stats.HeadItems)
		cardinality := s.Cardinality("default", signal.Metric, 10)
		require.Equal(t, "resident_head", cardinality.IndexScope)
		require.True(t, cardinality.TotalSeriesComplete)
		require.Zero(t, cardinality.DistinctLabelNames)
		it, err := s.Fetcher("default").Fetch(ctx, fetch.Request{Start: 0, End: 1000, Matchers: []fetch.Matcher{nameMatcher("one")}})
		require.NoError(t, err)
		rows, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.NoError(t, it.Close())
		require.Len(t, rows, 1)
		require.Equal(t, []float64{1, 2}, rows[0].Values)
	}
	check(s)
	require.NoError(t, s.Close(ctx))
	s = open()
	t.Cleanup(func() { require.NoError(t, s.Close(ctx)) })
	check(s)
}

func TestMetricResidentHeadBytesValidation(t *testing.T) {
	t.Parallel()
	for _, bytes := range []int64{-1, 0, 1 << 20} {
		o := Options{MetricResidentHeadBytes: bytes}
		if bytes < 0 {
			require.Error(t, o.validate())
		} else {
			require.NoError(t, o.validate())
		}
	}
}

func TestSeparateSeriesFacadeFlushReopen(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *Storage {
		t.Helper()
		be, err := file.New(dir)
		require.NoError(t, err)
		s, err := Open(ctx, Options{FlushInterval: -1}, WithBackend(be))
		require.NoError(t, err)
		return s
	}
	s := open()
	for range 2 {
		acc, err := s.WriteMetrics(ctx, gaugeBatch("api", "one", []int64{100, 200}, []float64{1, 2}))
		require.NoError(t, err)
		require.EqualValues(t, 2, acc.Accepted)
		eng, err := s.engineFor("default")
		require.NoError(t, err)
		require.NoError(t, eng.Flush(ctx))
	}
	require.NoError(t, s.Close(ctx))
	be, err := file.New(dir)
	require.NoError(t, err)
	catalog, err := bucketindex.Load(ctx, be, "default/metrics/"+bucketindex.Object)
	require.NoError(t, err)
	require.NotEmpty(t, catalog.SeriesRoots)
	s = open()
	it, err := s.Fetcher("default").Fetch(ctx, fetch.Request{Start: 0, End: 1000, Matchers: []fetch.Matcher{nameMatcher("one")}})
	require.NoError(t, err)
	rows, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.NoError(t, it.Close())
	require.Len(t, rows, 1)
	require.Equal(t, []float64{1, 2}, rows[0].Values)
	require.NoError(t, s.Close(ctx))
}

func TestLegacyMetricCatalogUsesDiskIndexes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	const prefix = "default/metrics"
	old := engine.New(engine.Config{Backend: be, Prefix: prefix})
	identity := signal.Series{Attributes: signal.NewAttributes(
		signal.KeyValue{Key: []byte("__name__"), Value: signal.StringValue([]byte("legacy"))},
	)}
	ok, err := old.Append(identity, 100, 42)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, old.Close(ctx))

	s, err := Open(ctx, Options{Backend: be, FlushInterval: -1})
	if signal.MetricSeriesIDBits == 64 {
		require.ErrorContains(t, err, "build-selected ID format disagree")
		return
	}
	require.NoError(t, err)
	request := fetch.Request{Start: 0, End: 200, Matchers: []fetch.Matcher{nameMatcher("legacy")}}
	it, err := s.Fetcher("default").Fetch(ctx, request)
	require.NoError(t, err)
	rows, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, []float64{42}, rows[0].Values)

	written, err := s.WriteMetrics(ctx, gaugeBatch("api", "new_metric", []int64{100}, []float64{1}))
	require.NoError(t, err)
	require.EqualValues(t, 1, written.Accepted)
	require.NoError(t, s.Close(ctx))

	catalog, err := bucketindex.Load(ctx, be, prefix+"/"+bucketindex.Object)
	require.NoError(t, err)
	require.Empty(t, catalog.SeriesRoots)
	require.Len(t, catalog.Entries, 2)
	writtenIndexes := 0
	for _, part := range catalog.Entries {
		if _, found, err := backend.NativeSizeOf(ctx, be, part.Prefix+"/series-index"); err == nil && found {
			writtenIndexes++
		}
	}
	require.Equal(t, 1, writtenIndexes)
}

func TestDefaultMetricLayoutFollowsBackendCapabilities(t *testing.T) {
	t.Parallel()
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	for _, tc := range []struct {
		name           string
		be             backend.Backend
		cluster        *cluster.Config
		disk, separate bool
	}{
		{name: "memory", be: backend.Memory()},
		{name: "standalone", be: files, disk: true, separate: true},
		{name: "private disk cluster", be: files, cluster: &cluster.Config{PrivateBackend: true}, disk: true, separate: true},
		{name: "without bounded reads", be: durableBackend{backend.Memory()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &Storage{opts: Options{Backend: tc.be, Cluster: tc.cluster}}
			disk, separate, err := s.selectMetricSeriesLayout(t.Context(), tc.be, "default/metrics")
			require.NoError(t, err)
			require.Equal(t, tc.disk, disk)
			require.Equal(t, tc.separate, separate)
		})
	}
}
