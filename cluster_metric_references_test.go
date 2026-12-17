package storage

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/s3/s3test"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/etcd/etcdtest"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal/metric"
)

//nolint:paralleltest // Owns an embedded etcd.
func TestSharedMetricReferencesHandoff(t *testing.T) {
	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	newBackend := s3test.Shared(t, "shared-metric-references")
	be := newBackend()
	open := func(id string) *Storage {
		t.Helper()
		s, err := Open(ctx, Options{
			Backend: newBackend(), WALDir: t.TempDir(), FlushInterval: -1,
			MetricSeriesReferences: true,
			Cluster: &cluster.Config{
				Etcd: []string{endpoint}, Self: etcd.Member{ID: id, Addr: "127.0.0.1:0"}, RF: 2,
			},
		})
		require.NoError(t, err)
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
	load := func() *bucketindex.Index {
		t.Helper()
		ix, err := bucketindex.Load(ctx, be, "default/metrics/"+bucketindex.Object)
		require.NoError(t, err)
		return ix
	}

	flush(primary, 100, 0, 64)
	flush(primary, 200, 0, 64)
	before := load()
	require.EqualValues(t, 64, before.MetricRefHighWater)
	require.Len(t, before.MetricSeriesRanges, 1)
	var compact bool
	for _, entry := range before.Entries {
		r, err := block.OpenPart(ctx, be, entry.Prefix)
		require.NoError(t, err)
		compact = compact || r.Manifest().RequiresMetricReferences()
		require.NoError(t, r.Close())
	}
	require.True(t, compact)

	replica.maintain(ctx)
	require.NoError(t, primary.Close(ctx))
	require.Eventually(t, func() bool { return ringSize(replica) == 1 }, 10*time.Second, 25*time.Millisecond)
	flush(replica, 300, 64, 1)
	after := load()
	require.Greater(t, after.Generation.Term, before.Generation.Term)
	require.EqualValues(t, 65, after.MetricRefHighWater)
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

func TestPrivateMetricReferencesRequireSharedCatalog(t *testing.T) {
	t.Parallel()
	opts := Options{MetricSeriesReferences: true, Cluster: &cluster.Config{PrivateBackend: true}}
	require.ErrorContains(t, opts.validate(), "requires a single catalog")
}
