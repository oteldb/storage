package partsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

func TestRejectSeriesCatalogBytes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		raw  []byte
		bad  bool
	}{
		{name: "empty"},
		{name: "short", raw: []byte("BI")},
		{name: "legacy", raw: []byte{'B', 'I', 8}},
		{name: "other magic", raw: []byte{'B', 'X', 9}},
		{name: "series header only", raw: []byte{'B', 'I', 9}, bad: true},
		{name: "future header", raw: []byte{'B', 'I', 255}, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := rejectSeriesCatalogBytes(tc.raw)
			if tc.bad {
				require.ErrorIs(t, err, errSeparateSeries)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDescriptorMirrorDoesNotOverwriteConcurrentCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := backend.Memory()
	const key = "tenant/metrics/" + bucketindex.Object
	local := &bucketindex.Index{MetricFeatures: bucketindex.MetricFeatureSharedSeries}
	version, err := local.Save(ctx, be, key, backend.VersionAbsent)
	require.NoError(t, err)

	published := *local
	published.Generation = bucketindex.Generation{Term: 2, Counter: 2}
	_, err = published.Save(ctx, be, key, version)
	require.NoError(t, err)

	mirror := *local
	mirror.Generation = bucketindex.Generation{Term: 2, Counter: 1}
	err = installIndex(ctx, be, key, &mirror, mirror.AppendBinary(nil), local, version)
	require.ErrorIs(t, err, bucketindex.ErrConflict)
	actual, err := bucketindex.Load(ctx, be, key)
	require.NoError(t, err)
	require.Equal(t, published.Generation, actual.Generation)
}

func TestDescriptorMirrorPreservesMetricRefHighWater(t *testing.T) {
	t.Parallel()
	local := &bucketindex.Index{MetricFeatures: bucketindex.MetricFeatureSharedSeries}
	_, err := local.ReserveMetricSeriesRefs(100)
	require.NoError(t, err)
	remote := &bucketindex.Index{MetricFeatures: bucketindex.MetricFeatureSharedSeries}
	_, err = remote.ReserveMetricSeriesRefs(10)
	require.NoError(t, err)
	merged, raw, err := mergeMirrorSeries(remote, remote.AppendBinary(nil), local)
	require.NoError(t, err)
	require.EqualValues(t, 100, merged.MetricRefHighWater)
	decoded, err := bucketindex.Decode(raw)
	require.NoError(t, err)
	require.Equal(t, merged, decoded)
	require.EqualValues(t, 10, remote.MetricRefHighWater)
}
