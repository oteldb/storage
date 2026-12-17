package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/s3/s3test"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/etcd/etcdtest"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

//nolint:paralleltest // Owns an embedded etcd.
func TestClusterSharedMetricSeries(t *testing.T) {
	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	newBackend := s3test.Shared(t, "shared-metrics")
	walDirs := map[string]string{"node-a": t.TempDir(), "node-b": t.TempDir()}
	open := func(id string) *Storage {
		t.Helper()
		s, err := Open(ctx, Options{
			Backend: newBackend(), WALDir: walDirs[id], FlushInterval: -1,
			Cluster: &cluster.Config{
				Etcd: []string{endpoint}, Self: etcd.Member{ID: id, Addr: "127.0.0.1:0"},
				RF: 2,
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
		return s
	}
	nodes := map[string]*Storage{"node-a": open("node-a"), "node-b": open("node-b")}
	awaitMembership(t, nodes)
	primaryMember, ok := nodes["node-a"].cluster.membership.Ring().Primary([]byte("default"))
	require.True(t, ok)
	primary := nodes[primaryMember.ID]
	replicaID := "node-a"
	if replicaID == primaryMember.ID {
		replicaID = "node-b"
	}
	replica := nodes[replicaID]
	be := newBackend()
	const indexKey = "default/metrics/" + bucketindex.Object
	load := func() *bucketindex.Index {
		t.Helper()
		ix, err := bucketindex.Load(ctx, be, indexKey)
		require.NoError(t, err)
		require.NotZero(t, ix.MetricFeatures&bucketindex.MetricFeatureSharedSeries)
		return ix
	}
	write := func(s *Storage, name string, ts int64, value float64) {
		t.Helper()
		n, err := s.WriteMetrics(ctx, gaugeBatch("api", name, []int64{ts}, []float64{value}))
		require.NoError(t, err)
		require.EqualValues(t, 1, n.Accepted)
	}
	read := func(f fetch.Fetcher, name string, values ...float64) {
		t.Helper()
		it, err := f.Fetch(ctx, fetch.Request{Start: 0, End: 1000, Matchers: []fetch.Matcher{nameMatcher(name)}})
		require.NoError(t, err)
		got, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.NoError(t, it.Close())
		require.Len(t, got, 1)
		require.Equal(t, values, got[0].Values)
	}

	write(primary, "requests", 100, 1)
	primary.maintain(ctx)
	initial := load()
	require.Len(t, initial.Entries, 1)
	require.Len(t, initial.SeriesRoots, 1)
	require.NotZero(t, initial.WriterEpoch(primaryMember.ID))
	firstPart := initial.Entries[0].Prefix
	_, err := be.Read(ctx, firstPart+"/identity")
	require.ErrorIs(t, err, backend.ErrNotExist)
	_, err = be.Read(ctx, firstPart+"/series-ref")
	require.NoError(t, err)
	checkCoverage := func(ix *bucketindex.Index) {
		t.Helper()
		for _, part := range ix.Entries {
			raw, err := be.Read(ctx, watermark.Key(part.Prefix))
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(raw), 4)
			require.Equal(t, "SMAQ", string(raw[:4]))
		}
	}
	checkCoverage(initial)

	replica.maintain(ctx)
	re, ok := replica.lookupEngine("default")
	require.True(t, ok)
	require.Zero(t, re.HeadSampleCount(), "replica can prove the sample is flushed")
	read(re, "requests", 1)

	pe, ok := primary.lookupEngine("default")
	require.True(t, ok)
	write(primary, "requests", 200, 2)
	require.NoError(t, pe.Flush(ctx))
	require.Equal(t, initial.SeriesRoots, load().SeriesRoots, "returning series reuses its descriptor")
	write(primary, "jobs", 300, 3)
	require.NoError(t, pe.Flush(ctx))
	before := load()
	require.Len(t, before.SeriesRoots, 2)
	changed, err := pe.MergeSeriesStep(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	after := load()
	require.Equal(t, before.Entries, after.Entries, "descriptor compaction leaves sample parts intact")
	require.Len(t, after.SeriesRoots, 1)
	require.Equal(t, before.SeriesRoots, after.RetiredSeriesRoots)

	require.NoError(t, primary.Close(ctx))
	require.Eventually(t, func() bool { return ringSize(replica) == 1 }, 10*time.Second, 25*time.Millisecond)
	replica.maintain(ctx)
	write(replica, "requests", 400, 4)
	require.NoError(t, re.Flush(ctx))
	current := load()
	require.Greater(t, current.Generation.Term, initial.Generation.Term)
	require.Equal(t, after.SeriesRoots, current.SeriesRoots)
	require.Equal(t, before.WriterEpoch(primaryMember.ID), current.WriterEpoch(primaryMember.ID))
	require.NotZero(t, current.WriterEpoch(replicaID))
	changed, err = re.MergeSamplesStep(ctx, engine.MergeOptions{Force: true})
	require.NoError(t, err)
	require.True(t, changed)
	merged := load()
	checkCoverage(merged)
	require.Less(t, len(merged.Entries), len(current.Entries))
	require.Equal(t, current.SeriesRoots, merged.SeriesRoots, "sample compaction leaves descriptors intact")
	read(re, "requests", 1, 2, 4)
	read(re, "jobs", 3)

	// A restarted member can recover the layout from the existing catalog.
	restarted := open(primaryMember.ID)
	recovered, ok := restarted.lookupEngine("default")
	require.True(t, ok)
	require.Equal(t, len(merged.Entries), recovered.PartCount())
	read(recovered, "requests", 1, 2, 4)
}

func TestSharedMetricSeriesLayoutSelection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := s3test.Backend(t, "layout")
	const prefix = "default/metrics"
	s := &Storage{opts: Options{Backend: be, Cluster: &cluster.Config{}}}

	disk, separate, err := s.selectMetricSeriesLayout(ctx, be, prefix)
	require.NoError(t, err)
	require.True(t, disk)
	require.True(t, separate)

	ix := bucketindex.Index{Generation: bucketindex.Generation{Term: 1, Counter: 1}}
	require.NoError(t, be.Write(ctx, prefix+"/"+bucketindex.Object, ix.AppendBinary(nil)))
	_, separate, err = s.selectMetricSeriesLayout(ctx, be, prefix)
	if signal.MetricSeriesIDBits == 64 {
		require.ErrorContains(t, err, "build-selected ID format disagree")
	} else {
		require.NoError(t, err)
		require.False(t, separate, "an existing inline catalog retains its layout even when empty")
	}

	ix.MetricFeatures = bucketindex.MetricFeatureSharedSeries
	if signal.MetricSeriesIDBits == 64 {
		ix.MetricFeatures |= bucketindex.MetricFeatureAssignedIDs
	}
	require.NoError(t, be.Write(ctx, prefix+"/"+bucketindex.Object, ix.AppendBinary(nil)))
	_, separate, err = s.selectMetricSeriesLayout(ctx, be, prefix)
	require.NoError(t, err)
	require.True(t, separate, "a persisted separate catalog can reopen before its first flush")

	s.opts.Cluster.PrivateBackend = true
	_, separate, err = s.selectMetricSeriesLayout(ctx, be, "private/metrics")
	require.NoError(t, err)
	require.True(t, separate, "fresh private catalogs use separate descriptors")
}
