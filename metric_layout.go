package storage

import (
	"cmp"
	"context"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/engine"
)

func (o *Options) canOverlapMetricFlush() bool {
	return o.Backend != nil && !o.Backend.IsEphemeral() && o.Cluster == nil && !o.ReadOnly &&
		(o.walEnabled() || o.WALSync == WALNone)
}

func (o *Options) metricResidentHeadBytes() int64 {
	return cmp.Or(o.MetricResidentHeadBytes, 128<<20)
}

func (o *Options) metricPressureGenerations() int {
	if o.metricIngestionDefaults && o.MetricPressureGenerations == 0 {
		return 2
	}
	return o.MetricPressureGenerations
}

func (o *Options) applyMetricIngestionDefaults(cfg *engine.Config) {
	if !o.metricIngestionDefaults {
		return
	}
	cfg.MetricSeriesChunks = cfg.MetricSeriesChunks || !cfg.Backend.IsEphemeral()
	if !cfg.DiskSeries || !o.canOverlapMetricFlush() {
		cfg.PressureGenerations, cfg.HeadRotationBytes = 0, 0
		return
	}
	cfg.AsyncPressureFlush = true
	cfg.PressureGenerations = o.metricPressureGenerations()
	if cfg.PressureGenerations == 2 {
		cfg.HeadRotationBytes = cmp.Or(cfg.HeadRotationBytes, o.metricResidentHeadBytes()/2)
		cfg.PackedWAL = cfg.SeparateSeries && cfg.WAL != nil && cfg.HeadRotationBytes > 0
	}
}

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
