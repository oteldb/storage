package storage

import (
	"context"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

// selectMetricSeriesLayout keeps the catalog's existing layout. A fresh
// standalone backend with bounded reads starts with separate series metadata.
func (s *Storage) selectMetricSeriesLayout(ctx context.Context, be backend.Backend, prefix string) (disk, separate bool, err error) {
	if be.IsEphemeral() {
		return false, false, nil
	}
	_, sizes := s.opts.Backend.(backend.NativeSizer)
	disk = sizes && backend.RangesNatively(ctx, be, prefix+"/smax")
	if s.opts.Cluster != nil {
		return disk, false, nil
	}
	catalog, version, err := bucketindex.LoadVersioned(ctx, be, prefix+"/"+bucketindex.Object)
	if err != nil {
		return false, false, err
	}
	if catalog.CompactMetricMetadata || len(catalog.SeriesRoots) > 0 || len(catalog.RetiredSeriesRoots) > 0 {
		return true, true, nil
	}
	if version != backend.VersionAbsent {
		return disk, false, nil
	}
	return disk, disk, nil
}
