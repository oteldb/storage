package partsync_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster/partsync"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
)

func seriesRootObjects(t *testing.T, be backend.Backend, prefix string, ix *bucketindex.Index) {
	t.Helper()
	root := prefix + "/s-root"
	ix.SeriesRoots = []bucketindex.SeriesRoot{{Prefix: root, ManifestDigest: [32]byte{1}}}
	require.NoError(t, be.Write(t.Context(), root+"/manifest", []byte("metadata manifest")))
	require.NoError(t, be.Write(t.Context(), root+"/series-index", []byte("metadata index")))
}

func snapshotObjects(t *testing.T, be backend.Backend) map[string][]byte {
	t.Helper()
	keys, err := be.List(t.Context(), "")
	require.NoError(t, err)
	out := make(map[string][]byte, len(keys))
	for _, key := range keys {
		out[key], err = be.Read(t.Context(), key)
		require.NoError(t, err)
	}
	return out
}

func TestSyncRejectsSeparateSeriesWithoutMutation(t *testing.T) {
	t.Parallel()
	for _, location := range []string{"local", "peer", "older peer"} {
		t.Run(location, func(t *testing.T) {
			t.Parallel()
			local, peer, old := backend.Memory(), backend.Memory(), backend.Memory()
			const prefix = "tenant/metrics"
			localIndex := &bucketindex.Index{Generation: gen(1, 1)}
			peerIndex := &bucketindex.Index{Generation: gen(1, 2)}
			oldIndex := &bucketindex.Index{Generation: gen(1, 0)}
			writePart(t, local, localIndex, prefix, 1, 1, 2)
			writePart(t, peer, peerIndex, prefix, 2, 3, 4)
			switch location {
			case "local":
				seriesRootObjects(t, local, prefix, localIndex)
			case "peer":
				seriesRootObjects(t, peer, prefix, peerIndex)
			case "older peer":
				seriesRootObjects(t, old, prefix, oldIndex)
			}
			saveIndex(t, local, prefix, localIndex)
			saveIndex(t, peer, prefix, peerIndex)
			saveIndex(t, old, prefix, oldIndex)
			beforeLocal, beforePeer, beforeOld := snapshotObjects(t, local), snapshotObjects(t, peer), snapshotObjects(t, old)
			s := partsync.New(local, &partsync.Client{})
			peers := []string{serve(t, peer), serve(t, old)}
			for range 3 {
				stats, err := s.Sync(t.Context(), prefix, peers, false, func(string) bool { return true })
				require.ErrorContains(t, err, "separate series catalogs are unsupported")
				require.Zero(t, stats.Copied)
				require.Zero(t, stats.Pruned)
				require.Equal(t, beforeLocal, snapshotObjects(t, local))
				require.Equal(t, beforePeer, snapshotObjects(t, peer))
				require.Equal(t, beforeOld, snapshotObjects(t, old))
			}
		})
	}
}

func TestRepairRejectsSeparateSeriesWithoutFallback(t *testing.T) {
	t.Parallel()
	for _, location := range []string{"local", "peer"} {
		t.Run(location, func(t *testing.T) {
			t.Parallel()
			local, peer, invalid := backend.Memory(), backend.Memory(), backend.Memory()
			const prefix = "tenant/metrics"
			localIndex, peerIndex := &bucketindex.Index{}, &bucketindex.Index{}
			part := writeBlockPart(t, peer, peerIndex, prefix, "numeric", bucketindex.Range(0, 1, 1), 0)
			if location == "local" {
				seriesRootObjects(t, local, prefix, localIndex)
			} else {
				seriesRootObjects(t, peer, prefix, peerIndex)
			}
			saveIndex(t, local, prefix, localIndex)
			saveIndex(t, peer, prefix, peerIndex)
			require.NoError(t, invalid.Write(t.Context(), prefix+"/"+bucketindex.Object, []byte("corrupt")))
			beforeLocal, beforePeer := snapshotObjects(t, local), snapshotObjects(t, peer)
			s := partsync.New(local, &partsync.Client{})
			results := s.FetchWants(t.Context(), prefix, []string{serve(t, invalid), serve(t, peer)},
				[]bucketindex.Want{{Prefix: part, Blocks: bucketindex.Range(0, 1, 1)}})
			require.Len(t, results, 1)
			require.ErrorContains(t, results[0].Err, "separate series catalogs are unsupported")
			require.False(t, results[0].OK)
			require.Equal(t, beforeLocal, snapshotObjects(t, local))
			require.Equal(t, beforePeer, snapshotObjects(t, peer))
		})
	}
}

func TestBrokenSeriesCatalogCannotAuthorizeSyncOrRepair(t *testing.T) {
	t.Parallel()
	for _, location := range []string{"local", "peer"} {
		for _, damage := range []string{"truncated", "future version"} {
			t.Run(location+"/"+damage, func(t *testing.T) {
				t.Parallel()
				local, peer, legacy := backend.Memory(), backend.Memory(), backend.Memory()
				const prefix = "tenant/metrics"
				key := prefix + "/" + bucketindex.Object
				localIndex := &bucketindex.Index{Generation: gen(1, 1)}
				peerIndex := &bucketindex.Index{Generation: gen(1, 2)}
				writePart(t, local, localIndex, prefix, 1, 1, 2)
				writePart(t, peer, peerIndex, prefix, 2, 3, 4)
				broken := peer
				if location == "local" {
					broken = local
					seriesRootObjects(t, local, prefix, localIndex)
				} else {
					seriesRootObjects(t, peer, prefix, peerIndex)
				}
				saveIndex(t, local, prefix, localIndex)
				saveIndex(t, peer, prefix, peerIndex)
				saveIndex(t, legacy, prefix, &bucketindex.Index{Generation: gen(1, 3)})
				raw, err := broken.Read(t.Context(), key)
				require.NoError(t, err)
				if damage == "truncated" {
					raw = raw[:len(raw)-1]
				} else {
					raw[2] = 10
				}
				require.NoError(t, broken.Write(t.Context(), key, raw))
				beforeLocal, beforePeer := snapshotObjects(t, local), snapshotObjects(t, peer)
				s := partsync.New(local, &partsync.Client{})
				peers := []string{serve(t, legacy), serve(t, peer)}
				stats, err := s.Sync(t.Context(), prefix, peers, false, func(string) bool { return true })
				require.ErrorContains(t, err, "separate series catalogs are unsupported")
				require.Zero(t, stats.Copied)
				require.Zero(t, stats.Pruned)
				results := s.FetchWants(t.Context(), prefix, peers,
					[]bucketindex.Want{{Prefix: peerIndex.Entries[0].Prefix}})
				require.Len(t, results, 1)
				require.ErrorContains(t, results[0].Err, "separate series catalogs are unsupported")
				require.False(t, results[0].OK)
				require.Equal(t, beforeLocal, snapshotObjects(t, local))
				require.Equal(t, beforePeer, snapshotObjects(t, peer))
			})
		}
	}
}

func TestSyncRequiresDescriptorClosure(t *testing.T) {
	t.Parallel()
	for _, missing := range []string{"", "/manifest", "/series-index", "/c/0"} {
		t.Run(missing, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			peer := backend.Memory()
			local, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			const prefix = "tenant/metrics"
			root := writeDescriptor(t, peer, prefix+"/s-root")
			ix := &bucketindex.Index{
				Generation:     gen(1, 2),
				MetricFeatures: bucketindex.MetricFeatureSharedSeries,
				SeriesRoots:    []bucketindex.SeriesRoot{root},
			}
			writePart(t, peer, ix, prefix, 1, 1, 2)
			saveIndex(t, peer, prefix, ix)

			if missing != "" {
				require.NoError(t, peer.Delete(ctx, root.Prefix+missing))
			}
			syncer := partsync.New(local, &partsync.Client{})
			st, err := syncer.Sync(ctx, prefix, []string{serve(t, peer)}, false, nil)
			if missing != "" {
				require.ErrorIs(t, err, backend.ErrNotExist)
				require.False(t, st.Synced)
				_, err := local.Read(ctx, prefix+"/"+bucketindex.Object)
				require.ErrorIs(t, err, backend.ErrNotExist)
				return
			}
			require.NoError(t, err)
			require.True(t, st.Synced)
			installed, err := bucketindex.Load(ctx, local, prefix+"/"+bucketindex.Object)
			require.NoError(t, err)
			require.Equal(t, ix.SeriesRoots, installed.SeriesRoots)
			run, err := seriestable.Open(ctx, local, root.Prefix, root.ManifestDigest)
			require.NoError(t, err)
			require.NoError(t, run.Close())
		})
	}
}

func TestSyncRetainsDescriptorsOmittedByNewOwner(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const prefix = "tenant/metrics"
	local, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	peer := backend.Memory()
	original := writeDescriptor(t, local, prefix+"/s-original")
	next := writeDescriptor(t, peer, prefix+"/s-next")
	for _, tc := range []struct {
		store backend.Backend
		root  bucketindex.SeriesRoot
		term  uint64
	}{
		{local, original, 1},
		{peer, next, 2},
	} {
		saveIndex(t, tc.store, prefix, &bucketindex.Index{
			Generation:     gen(tc.term, 1),
			MetricFeatures: bucketindex.MetricFeatureSharedSeries,
			SeriesRoots:    []bucketindex.SeriesRoot{tc.root},
		})
	}
	addr := serve(t, peer)
	syncer := partsync.New(local, &partsync.Client{})
	for range 3 {
		_, err := syncer.Sync(ctx, prefix, []string{addr}, false, nil)
		require.NoError(t, err)
	}
	installed, err := bucketindex.Load(ctx, local, prefix+"/"+bucketindex.Object)
	require.NoError(t, err)
	require.Equal(t, []bucketindex.SeriesRoot{next, original}, installed.SeriesRoots)
	_, err = local.Read(ctx, original.Prefix+"/manifest")
	require.NoError(t, err)
}

func writeDescriptor(t *testing.T, be backend.Backend, prefix string) bucketindex.SeriesRoot {
	t.Helper()
	var builder seriestable.Builder
	s := signal.Series{Attributes: signal.NewAttributes(signal.KeyValue{
		Key: []byte("name"), Value: signal.StringValue([]byte(prefix)),
	})}
	require.NoError(t, builder.Add(s.Hash(), s))
	run, err := seriestable.Write(t.Context(), be, prefix, &builder)
	require.NoError(t, err)
	defer func() { require.NoError(t, run.Close()) }()
	return bucketindex.SeriesRoot{Prefix: prefix, ManifestDigest: run.Digest()}
}

func TestSyncRetiredDescriptorNeedsTwoPasses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const prefix = "tenant/metrics"
	local, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	peer := backend.Memory()
	original := writeDescriptor(t, local, prefix+"/s-original")
	next := writeDescriptor(t, peer, prefix+"/s-next")
	saveIndex(t, local, prefix, &bucketindex.Index{
		Generation:     gen(1, 1),
		MetricFeatures: bucketindex.MetricFeatureSharedSeries,
		SeriesRoots:    []bucketindex.SeriesRoot{original},
	})
	saveIndex(t, peer, prefix, &bucketindex.Index{
		Generation:         gen(2, 1),
		MetricFeatures:     bucketindex.MetricFeatureSharedSeries,
		SeriesRoots:        []bucketindex.SeriesRoot{next},
		RetiredSeriesRoots: []bucketindex.SeriesRoot{original},
	})
	addr := serve(t, peer)
	syncer := partsync.New(local, &partsync.Client{})
	keep := func(string) bool { return true }
	_, err = syncer.Sync(ctx, prefix, []string{addr}, false, keep)
	require.NoError(t, err)
	_, err = local.Read(ctx, original.Prefix+"/manifest")
	require.NoError(t, err)

	st, err := syncer.Sync(ctx, prefix, []string{addr}, false, keep)
	require.NoError(t, err)
	require.Positive(t, st.Pruned)
	_, err = local.Read(ctx, original.Prefix+"/manifest")
	require.ErrorIs(t, err, backend.ErrNotExist)
}

func TestRepairCopiesDescriptorDependencies(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		t.Run(strconv.FormatBool(missing), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			const prefix = "tenant/metrics"
			local, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			peer := backend.Memory()
			root := writeDescriptor(t, peer, prefix+"/s-repair")
			ix := &bucketindex.Index{
				Generation: gen(2, 1), MetricFeatures: bucketindex.MetricFeatureSharedSeries,
				SeriesRoots: []bucketindex.SeriesRoot{root},
			}
			blocks := bucketindex.Range(1, 1, 1)
			part := writeBlockPart(t, peer, ix, prefix, "numeric", blocks, 0)
			saveIndex(t, peer, prefix, ix)
			if missing {
				require.NoError(t, peer.Delete(ctx, root.Prefix+"/series-index"))
			}

			s := partsync.New(local, &partsync.Client{})
			results := s.FetchWants(ctx, prefix, []string{serve(t, peer)}, []bucketindex.Want{{Prefix: part, Blocks: blocks}})
			require.Len(t, results, 1)
			if missing {
				require.Error(t, results[0].Err)
				require.False(t, results[0].OK)
				_, err := local.Read(ctx, part+"/manifest")
				require.ErrorIs(t, err, backend.ErrNotExist)
				return
			}
			require.NoError(t, results[0].Err)
			require.True(t, results[0].OK)
			require.Equal(t, []bucketindex.SeriesRoot{root}, results[0].SeriesRoots)
			run, err := seriestable.Open(ctx, local, root.Prefix, root.ManifestDigest)
			require.NoError(t, err)
			require.NoError(t, run.Close())
			_, err = local.Read(ctx, prefix+"/"+bucketindex.Object)
			require.ErrorIs(t, err, backend.ErrNotExist, "repair leaves catalog publication to the fenced engine")
		})
	}
}
