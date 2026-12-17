//go:build oteldb_metric_series_ids_64

package storage

import (
	"context"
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
)

//nolint:paralleltest // Owns an embedded etcd.
func TestAssignedClusterMetricHandoff(t *testing.T) {
	for _, top := range []struct {
		name    string
		private bool
	}{{"shared", false}, {"private", true}} {
		t.Run(top.name, func(t *testing.T) {
			testAssignedMetricHandoff(t, top.private)
		})
	}
}

func testAssignedMetricHandoff(t *testing.T, private bool) {
	t.Helper()
	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	var newBackend func() backend.Backend
	if private {
		newBackend = func() backend.Backend {
			t.Helper()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			return be
		}
	} else {
		newBackend = s3test.Shared(t, "shared-assigned-metrics")
	}
	backends := make(map[*Storage]backend.Backend)
	open := func(id string) *Storage {
		t.Helper()
		be := newBackend()
		s, err := Open(ctx, Options{
			Backend: be, WALDir: t.TempDir(), FlushInterval: -1,
			Cluster: &cluster.Config{
				Etcd: []string{endpoint}, Self: etcd.Member{ID: id, Addr: "127.0.0.1:0"},
				RF: 2, PrivateBackend: private,
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
		backends[s] = be
		return s
	}
	nodes := map[string]*Storage{"node-a": open("node-a"), "node-b": open("node-b")}
	awaitMembership(t, nodes)
	owner, ok := nodes["node-a"].cluster.membership.Ring().Primary([]byte("default"))
	require.True(t, ok)
	primary, replica := nodes[owner.ID], nodes["node-a"]
	if primary == replica {
		replica = nodes["node-b"]
	}
	write := func(s *Storage, ts int64) {
		t.Helper()
		result, err := s.WriteMetrics(ctx, gaugeBatch("service", "assigned", []int64{ts}, []float64{float64(ts)}))
		require.NoError(t, err)
		require.EqualValues(t, 1, result.Accepted)
	}
	load := func(s *Storage) *bucketindex.Index {
		t.Helper()
		ix, err := bucketindex.Load(ctx, backends[s], "default/metrics/"+bucketindex.Object)
		require.NoError(t, err)
		require.NotZero(t, ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs)
		return ix
	}

	write(primary, 100)
	replicaEngine, ok := replica.lookupEngine("default")
	require.True(t, ok)
	require.Equal(t, 1, replicaEngine.HeadSampleCount())
	primaryEngine, ok := primary.lookupEngine("default")
	require.True(t, ok)
	require.NoError(t, primaryEngine.Flush(ctx))
	before := load(primary)
	require.Len(t, before.SeriesRoots, 1)
	require.Len(t, before.Entries, 1)
	r, err := block.OpenPart(ctx, backends[primary], before.Entries[0].Prefix)
	require.NoError(t, err)
	require.True(t, r.Manifest().RequiresAssignedMetricIDs())
	require.NoError(t, r.Close())

	replica.maintain(ctx)
	require.Zero(t, replicaEngine.HeadSampleCount())
	require.Equal(t, before.SeriesRoots, load(replica).SeriesRoots)
	require.NoError(t, primary.Close(ctx))
	require.Eventually(t, func() bool { return ringSize(replica) == 1 }, 10*time.Second, 25*time.Millisecond)
	write(replica, 200)
	require.NoError(t, replicaEngine.Flush(ctx))
	after := load(replica)
	require.Greater(t, after.Generation.Term, before.Generation.Term)
	require.Equal(t, before.SeriesRoots, after.SeriesRoots)
	got := queryEngine(t, replicaEngine, nameMatcher("assigned"))
	require.Len(t, got, 1)
	require.Equal(t, []float64{100, 200}, got[0].Values)
}
