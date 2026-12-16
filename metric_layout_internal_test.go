package storage

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestMetricIngestionDefaults(t *testing.T) {
	t.Parallel()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	for _, tc := range []struct {
		name                  string
		run                   Options
		disk, shared          bool
		chunks, async, packed bool
		generations           int
		rotation              int64
	}{
		{name: "memory", run: Options{Backend: backend.Memory()}},
		{
			name: "shared WAL", run: Options{Backend: files, WALDir: "wal"},
			disk: true, shared: true, chunks: true, async: true, packed: true, generations: 2, rotation: 64 << 20,
		},
		{
			name: "legacy WAL", run: Options{Backend: files, WALDir: "wal"},
			disk: true, chunks: true, async: true, generations: 2, rotation: 64 << 20,
		},
		{
			name: "WAL off", run: Options{Backend: files, WALSync: WALNone}, disk: true, shared: true,
			chunks: true, async: true, generations: 2, rotation: 64 << 20,
		},
		{
			name: "one generation", run: Options{Backend: files, WALDir: "wal", MetricPressureGenerations: 1},
			disk: true, shared: true, chunks: true, async: true, generations: 1,
		},
		{
			name: "fixed rotation", run: Options{
				Backend: files, WALDir: "wal", MetricResidentHeadBytes: 512 << 20, MetricHeadRotationBytes: 128 << 20,
			},
			disk: true, shared: true, chunks: true, async: true, packed: true, generations: 2, rotation: 128 << 20,
		},
		{
			name: "cluster", run: Options{Backend: files, WALDir: "wal", Cluster: &cluster.Config{}},
			disk: true, chunks: true,
		},
		{
			name: "cluster automatic resident target and explicit rotation",
			run: Options{Backend: files, WALDir: "wal", Cluster: &cluster.Config{PrivateBackend: true},
				MetricHeadRotationBytes: 192 << 20},
			disk: true, shared: true, chunks: true, async: true, generations: 2, rotation: 192 << 20,
		},
		{
			name: "read only", run: Options{Backend: files, ReadOnly: true, WALSync: WALNone},
			disk: true, shared: true, chunks: true,
		},
		{
			name: "no local WAL", run: Options{Backend: files}, disk: true, shared: true, chunks: true,
		},
		{
			name: "unbounded metadata reads", run: Options{Backend: files, WALDir: "wal"}, chunks: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := tc.run
			WithMetricIngestionDefaults()(&o)
			require.NoError(t, o.validateMetricLayout())
			cfg := engine.Config{
				Backend: o.Backend, DiskSeries: tc.disk, SeparateSeries: tc.shared,
				PrivateSeriesBackend: tc.shared && o.Cluster != nil && o.Cluster.PrivateBackend,
				HeadRotationBytes:    o.MetricHeadRotationBytes, PressureGenerations: o.MetricPressureGenerations,
			}
			if o.walEnabled() {
				cfg.WAL = new(wal.SegmentWriter)
			}
			o.applyMetricIngestionDefaults(&cfg)
			require.Equal(t, tc.chunks, cfg.MetricSeriesChunks)
			require.Equal(t, tc.async, cfg.AsyncPressureFlush)
			require.Equal(t, tc.packed && signal.MetricSeriesIDBits == 128, cfg.PackedWAL)
			require.Equal(t, tc.generations, cfg.PressureGenerations)
			require.Equal(t, tc.rotation, cfg.HeadRotationBytes)
		})
	}
}

func TestMetricIngestionDefaultsPreserveLegacyCatalog(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	files, err := backendfile.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	const prefix = "default/metrics"
	series := signal.Series{}
	legacy := engine.New(engine.Config{Backend: files, Prefix: prefix})
	_, err = legacy.Append(series, 100, 1)
	require.NoError(t, err)
	require.NoError(t, legacy.Close(ctx))

	s, err := Open(ctx, Options{Backend: files, WALDir: filepath.Join(dir, "wal"), FlushInterval: -1}, WithMetricIngestionDefaults())
	if signal.MetricSeriesIDBits == 64 {
		require.ErrorContains(t, err, "build-selected ID format disagree")
		return
	}
	require.NoError(t, err)
	eng, ok := s.lookupEngine(defaultTenant)
	require.True(t, ok)
	_, err = eng.Append(series, 200, 2)
	require.NoError(t, err)
	it, err := eng.Fetch(ctx, fetch.Request{Start: 1, End: 200})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []float64{1, 2}, batches[0].Values)
	require.NoError(t, s.Close(ctx))

	index, _, err := bucketindex.LoadVersioned(ctx, files, prefix+"/"+bucketindex.Object)
	require.NoError(t, err)
	require.False(t, index.CompactMetricMetadata)
	require.Zero(t, index.MetricFeatures&bucketindex.MetricFeaturePackedWAL)
}

func TestMetricIDBuildRejectsOtherCatalog(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	const key = "default/metrics/" + bucketindex.Object
	var ix bucketindex.Index
	if signal.MetricSeriesIDBits == 128 {
		ix.MetricFeatures = bucketindex.MetricFeatureAssignedIDs
	}
	_, err = ix.Save(ctx, files, key, backend.VersionAbsent)
	require.NoError(t, err)
	before, err := files.Read(ctx, key)
	require.NoError(t, err)
	_, err = Open(ctx, Options{Backend: files, FlushInterval: -1})
	require.ErrorContains(t, err, "build-selected ID format disagree")
	after, err := files.Read(ctx, key)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestMetric64BitBuildLeavesLegacyWALWithoutCatalog(t *testing.T) {
	t.Parallel()
	if signal.MetricSeriesIDBits != 64 {
		t.Skip("requires the 64-bit metric ID build")
	}
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	walDir := t.TempDir()
	w, err := wal.Create(filepath.Join(walDir, "default", "metrics"), 0)
	require.NoError(t, err)
	s := signal.Series{}
	id := s.Hash()
	require.NoError(t, w.WriteSeries(id, s))
	require.NoError(t, w.WriteSamples(id, []int64{100}, []float64{1}))
	require.NoError(t, w.Close())
	_, err = Open(ctx, Options{Backend: files, WALDir: walDir, FlushInterval: -1})
	require.ErrorContains(t, err, "existing metric WAL has no 64-bit catalog")
	_, err = files.Read(ctx, "default/metrics/"+bucketindex.Object)
	require.ErrorIs(t, err, backend.ErrNotExist)
}
