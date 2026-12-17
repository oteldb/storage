package storage

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/backend/s3/s3test"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/etcd/etcdtest"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

//nolint:paralleltest // Owns an embedded etcd.
func TestSharedMetricReferencesHandoff(t *testing.T) {
	testMetricReferencesHandoff(t, false)
}

//nolint:paralleltest // Owns an embedded etcd.
func TestPrivateMetricReferencesHandoff(t *testing.T) {
	testMetricReferencesHandoff(t, true)
}

func testMetricReferencesHandoff(t *testing.T, private bool) {
	t.Helper()
	if signal.MetricSeriesIDBits == 64 {
		t.Skip("this fixture checks the 128-bit catalog with compact references")
	}
	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	var newBackend func() backend.Backend
	if private {
		newBackend = func() backend.Backend {
			b, err := file.New(t.TempDir())
			require.NoError(t, err)
			return b
		}
	} else {
		newBackend = s3test.Shared(t, "shared-metric-references")
	}
	backends := make(map[*Storage]backend.Backend)
	open := func(id string) *Storage {
		t.Helper()
		be := newBackend()
		s, err := Open(ctx, Options{
			Backend: be, WALDir: t.TempDir(), FlushInterval: -1,
			MetricSeriesReferences: true,
			Cluster: &cluster.Config{
				Etcd: []string{endpoint}, Self: etcd.Member{ID: id, Addr: "127.0.0.1:0"}, RF: 2, PrivateBackend: private,
			},
		})
		require.NoError(t, err)
		backends[s] = be
		t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
		return s
	}
	nodes := map[string]*Storage{"node-a": open("node-a"), "node-b": open("node-b")}
	awaitMembership(t, nodes)
	member, ok := nodes["node-a"].cluster.membership.Ring().Primary([]byte("default"))
	require.True(t, ok)
	primary, replica := nodes[member.ID], nodes["node-a"]
	if replica == primary {
		replica = nodes["node-b"]
	}
	flush := func(s *Storage, ts int64, first, count int) {
		t.Helper()
		var batch metric.Metrics
		scope := batch.AddResource().AddScope()
		for i := range count {
			m := scope.AddMetric()
			m.Name = []byte("requests_" + strconv.Itoa(first+i))
			m.Kind = metric.KindGauge
			point := m.AddPoint()
			point.Ts, point.Value = ts, float64(ts)
		}
		result, err := s.WriteMetrics(ctx, batch)
		require.NoError(t, err)
		require.EqualValues(t, count, result.Accepted)
		e, ok := s.lookupEngine("default")
		require.True(t, ok)
		require.NoError(t, e.Flush(ctx))
	}
	load := func(s *Storage) *bucketindex.Index {
		t.Helper()
		ix, err := bucketindex.Load(ctx, backends[s], "default/metrics/"+bucketindex.Object)
		require.NoError(t, err)
		return ix
	}

	flush(primary, 100, 0, 64)
	flush(primary, 200, 0, 64)
	before := load(primary)
	require.EqualValues(t, 64, before.MetricRefHighWater)
	require.Len(t, before.MetricSeriesRanges, 1)
	var compact string
	for i := range before.Entries {
		prefix := before.Entries[i].Prefix
		r, err := block.OpenPart(ctx, backends[primary], prefix)
		require.NoError(t, err)
		if r.Manifest().RequiresMetricReferences() {
			compact = prefix
		}
		require.NoError(t, r.Close())
	}
	require.NotEmpty(t, compact)

	next := 64
	if private {
		require.NotZero(t, before.MetricSeriesRanges[0].Term)
		flush(primary, 250, 64, 64)
		next = 128
		e, ok := primary.lookupEngine("default")
		require.True(t, ok)
		changed, err := e.MergeSeriesStep(ctx, false)
		require.NoError(t, err)
		require.True(t, changed)
		replica.maintain(ctx)
		writer := backends[primary]
		require.NoError(t, writer.Delete(ctx, compact+"/manifest"))
		require.NoError(t, e.LoadPartsUnclaimed(ctx))
		require.NotZero(t, e.Stats().WantedParts)
		require.NoError(t, primary.Admin().CompactNow(ctx, "default", signal.Metric))
		require.Zero(t, e.Stats().WantedParts)
		require.Positive(t, e.RepairStats().Fetched)
	}
	replica.maintain(ctx)
	mark := load(primary).MetricRefHighWater
	require.NoError(t, primary.Close(ctx))
	require.Eventually(t, func() bool { return ringSize(replica) == 1 }, 10*time.Second, 25*time.Millisecond)
	flush(replica, 300, next, 1)
	after := load(replica)
	require.Greater(t, after.Generation.Term, before.Generation.Term)
	require.Greater(t, after.MetricRefHighWater, mark)
	require.Contains(t, after.MetricSeriesRanges, before.MetricSeriesRanges[0])

	it, err := replica.Fetcher("default").Fetch(ctx, fetch.Request{
		Start: 100, End: 300, Matchers: []fetch.Matcher{nameMatcher("requests_0")},
	})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []float64{100, 200}, batches[0].Values)
}
