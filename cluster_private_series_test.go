package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/etcd/etcdtest"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

//nolint:paralleltest // Owns an embedded etcd.
func TestClusterPrivateDescriptorRecoveryAndHandoff(t *testing.T) {
	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	dirs := map[string]string{"node-a": t.TempDir(), "node-b": t.TempDir()}
	openNode := func(id string) (*Storage, *file.File, error) {
		t.Helper()
		be, err := file.New(filepath.Join(dirs[id], "parts"))
		require.NoError(t, err)
		s, err := Open(ctx, Options{
			Backend: be, WALDir: filepath.Join(dirs[id], "wal"), FlushInterval: -1,
			Cluster: &cluster.Config{
				Etcd: []string{endpoint}, Self: etcd.Member{ID: id, Addr: "127.0.0.1:0"},
				RF: 2, PrivateBackend: true,
			},
		})
		return s, be, err
	}
	open := func(id string) (*Storage, *file.File) {
		t.Helper()
		s, be, err := openNode(id)
		require.NoError(t, err)
		return s, be
	}
	a, fa := open("node-a")
	b, fb := open("node-b")
	nodes := map[string]*Storage{"node-a": a, "node-b": b}
	t.Cleanup(func() {
		for _, node := range nodes {
			_ = node.Close(context.WithoutCancel(ctx))
		}
	})
	awaitMembership(t, nodes)
	leader, ok := a.cluster.membership.Ring().Primary([]byte("default"))
	require.True(t, ok)
	primary, primaryFiles, replica, replicaFiles := a, fa, b, fb
	if leader.ID == "node-b" {
		primary, primaryFiles, replica, replicaFiles = b, fb, a, fa
	}

	write := func(node *Storage, ts int64, value float64) {
		t.Helper()
		n, err := node.WriteMetrics(ctx, gaugeBatch("api", "requests", []int64{ts}, []float64{value}))
		require.NoError(t, err)
		require.EqualValues(t, 1, n.Accepted)
	}
	read := func(node *Storage, want ...float64) {
		t.Helper()
		e, ok := node.lookupEngine("default")
		require.True(t, ok)
		it, err := e.Fetch(ctx, fetch.Request{Start: 0, End: 1000, Matchers: []fetch.Matcher{nameMatcher("requests")}})
		require.NoError(t, err)
		rows, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, want, rows[0].Values)
	}

	write(primary, 100, 1)
	require.NoError(t, primary.Admin().Flush(ctx, "default", signal.Metric))
	replica.maintain(ctx)
	const index = "default/metrics/" + bucketindex.Object
	replicaCatalog, err := bucketindex.Load(ctx, replicaFiles, index)
	require.NoError(t, err)
	require.Len(t, replicaCatalog.SeriesRoots, 1)
	require.NotZero(t, replicaCatalog.MetricFeatures&bucketindex.MetricFeatureSharedSeries)
	read(replica, 1)

	write(primary, 200, 2)
	require.NoError(t, primary.cluster.close(ctx))
	crash(t, primary)
	require.NoError(t, primaryFiles.Delete(ctx, replicaCatalog.SeriesRoots[0].Prefix+"/series-index"))
	if primary.Uses64BitMetricSeriesIDs() {
		require.NotZero(t, replicaCatalog.MetricFeatures&bucketindex.MetricFeaturePrivateCatalogWAL)
		dir := filepath.Join(dirs[leader.ID], "wal", "default", "metrics")
		var registrations, samples int
		require.NoError(t, wal.ReplayDirFrom(dir, replicaCatalog.WriterEpoch(leader.ID), wal.Handlers{
			OnMetricRegistration: func(signal.MetricSeriesID, signal.Series) error {
				registrations++
				return nil
			},
			OnMetricSamples: func(_ signal.MetricSeriesID, ts []int64, _, _ []float64) error {
				samples += len(ts)
				return nil
			},
		}))
		require.Zero(t, registrations, "the retained WAL depends on the committed descriptor")
		require.Equal(t, 1, samples)

		segments, err := filepath.Glob(filepath.Join(dir, "*.wal"))
		require.NoError(t, err)
		require.Len(t, segments, 1)
		before, err := os.ReadFile(segments[0])
		require.NoError(t, err)

		manifest := replicaCatalog.SeriesRoots[0].Prefix + "/manifest"
		exact, err := replicaFiles.Read(ctx, manifest)
		require.NoError(t, err)
		require.NoError(t, replicaFiles.Write(ctx, manifest, []byte("wrong root")))
		partial, _, err := openNode(leader.ID)
		require.ErrorContains(t, err, "descriptor manifest digest")
		require.Nil(t, partial)
		after, err := os.ReadFile(segments[0])
		require.NoError(t, err)
		require.Equal(t, before, after, "failed repair preserves the old WAL")
		membership, err := replica.cluster.client.Get(ctx, cluster.DefaultRoot+"/members/"+leader.ID)
		require.NoError(t, err)
		require.Empty(t, membership.Kvs, "failed bootstrap never registers a member")
		require.NoError(t, replicaFiles.Write(ctx, manifest, exact))
	}
	restarted, _ := open(leader.ID)
	nodes[leader.ID] = restarted
	recovered, ok := restarted.lookupEngine("default")
	require.True(t, ok)
	require.Equal(t, !primary.Uses64BitMetricSeriesIDs(), recovered.IndexFenced())
	require.Equal(t, 1, recovered.HeadSampleCount(), "replay starts after the committed writer epoch")
	awaitMembership(t, nodes)
	require.Eventually(t, func() bool {
		restarted.maintain(ctx)
		return !recovered.IndexFenced()
	}, 10*time.Second, 25*time.Millisecond)
	read(restarted, 1, 2)

	// A sample part can be recovered independently while the catalog keeps its descriptor root.
	replica.maintain(ctx)
	repairedCatalog, err := bucketindex.Load(ctx, primaryFiles, index)
	require.NoError(t, err)
	require.NotEmpty(t, repairedCatalog.Entries)
	require.NoError(t, primaryFiles.Delete(ctx, repairedCatalog.Entries[0].Prefix+"/manifest"))
	require.NoError(t, recovered.LoadPartsUnclaimed(ctx))
	require.NotZero(t, recovered.Stats().WantedParts)
	require.NoError(t, restarted.Admin().CompactNow(ctx, "default", signal.Metric))
	require.Zero(t, recovered.Stats().WantedParts)
	require.Positive(t, recovered.RepairStats().Fetched)
	read(restarted, 1, 2)

	require.NoError(t, restarted.Close(ctx))
	require.Eventually(t, func() bool { return ringSize(replica) == 1 }, 10*time.Second, 25*time.Millisecond)
	replica.maintain(ctx)
	write(replica, 300, 3)
	require.NoError(t, replica.Admin().Flush(ctx, "default", signal.Metric))
	promoted, err := bucketindex.Load(ctx, replicaFiles, index)
	require.NoError(t, err)
	require.Greater(t, promoted.Generation.Term, replicaCatalog.Generation.Term)
	require.Equal(t, replicaCatalog.SeriesRoots, promoted.SeriesRoots, "handoff reuses the established descriptor")
	read(replica, 1, 2, 3)
}
