package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster"
)

func TestClusterMetricHeadTarget(t *testing.T) {
	t.Parallel()

	s := Storage{
		opts:             Options{Cluster: &cluster.Config{ShardsPerTenant: 4}},
		metricHeadBudget: 4 << 30,
	}
	for _, tc := range []struct {
		engines int64
		want    int64
	}{
		{0, 1 << 30},
		{1, 1 << 30},
		{4, 1 << 30},
		{8, 512 << 20},
	} {
		s.metricHeadEngines.Store(tc.engines)
		require.Equal(t, tc.want, s.metricHeadTarget())
	}
}
