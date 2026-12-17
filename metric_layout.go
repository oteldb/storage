package storage

import (
	"cmp"
	"context"
	"os"
	"path/filepath"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/signal"
)

func (o *Options) canOverlapMetricFlush() bool {
	if o.Backend == nil || o.Backend.IsEphemeral() || o.ReadOnly {
		return false
	}
	if o.Cluster != nil {
		return o.Cluster.PrivateBackend && o.walEnabled()
	}
	return o.walEnabled() || o.WALSync == WALNone
}

func (o *Options) automaticMetricHead() bool {
	return o.Cluster != nil && !o.ReadOnly && o.Backend != nil &&
		!o.Backend.IsEphemeral() && o.MetricResidentHeadBytes == 0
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

func (o *Options) uses64BitMetricIDs() bool {
	return signal.MetricSeriesIDBits == 64 && o.Backend != nil && !o.Backend.IsEphemeral()
}

func (o *Options) applyMetricIngestionDefaults(cfg *engine.Config) {
	if !o.metricIngestionDefaults {
		return
	}
	cfg.MetricSeriesChunks = cfg.MetricSeriesChunks || !cfg.Backend.IsEphemeral()
	if !cfg.DiskSeries || !o.canOverlapMetricFlush() ||
		o.Cluster != nil && (!cfg.PrivateSeriesBackend || o.metricPressureGenerations() != 2) {
		cfg.PressureGenerations, cfg.HeadRotationBytes = 0, 0
		return
	}
	cfg.AsyncPressureFlush = true
	cfg.PressureGenerations = o.metricPressureGenerations()
	if cfg.PressureGenerations == 2 {
		head := o.metricResidentHeadBytes()
		if cfg.ResidentHeadTarget != nil {
			head = cfg.ResidentHeadTarget()
		}
		rotation := max(head/2, 1)
		if cfg.SeparateSeries {
			// Leave room for the registry and two generations of samples.
			rotation = max(head/8, 1)
		}
		cfg.HeadRotationBytes = cmp.Or(cfg.HeadRotationBytes, rotation)
		cfg.PackedWAL = !o.uses64BitMetricIDs() && o.Cluster == nil && cfg.SeparateSeries && cfg.WAL != nil && cfg.HeadRotationBytes > 0
	}
}

func (o *Options) validateMetricCatalog(disk, separate bool) error {
	if o.uses64BitMetricIDs() && (!disk || !separate) {
		return errors.New("storage: the 64-bit metric ID build requires a durable separate-series catalog")
	}
	if o.MetricPackedWAL && !separate {
		return errors.New("storage: MetricPackedWAL requires a separate-series catalog")
	}
	if o.MetricSeriesReferences && !separate {
		return errors.New("storage: MetricSeriesReferences requires a separate-series catalog")
	}
	if o.MetricAsyncPressureFlush && !disk {
		return errors.New("storage: MetricAsyncPressureFlush requires bounded metadata reads")
	}
	return nil
}

// selectMetricSeriesLayout keeps the catalog's existing layout. A fresh
// durable backend with bounded reads uses separate metadata.
func (s *Storage) selectMetricSeriesLayout(ctx context.Context, be backend.Backend, prefix string) (disk, separate bool, err error) {
	if be.IsEphemeral() {
		return false, false, nil
	}
	_, sizes := s.opts.Backend.(backend.NativeSizer)
	disk = sizes && backend.RangesNatively(ctx, be, prefix+"/smax")
	key := prefix + "/" + bucketindex.Object
	catalog, version, err := bucketindex.LoadVersioned(ctx, be, key)
	if err != nil {
		return false, false, err
	}
	if err := s.validateMetricIDBuild(catalog, version, prefix); err != nil {
		return false, false, err
	}
	if catalog.MetricFeatures&bucketindex.MetricFeatureSharedSeries != 0 {
		if !disk || s.opts.Cluster == nil && !s.opts.ReadOnly {
			return false, false, errOptionInvalid("clustered separate series requires bounded reads and cluster or read-only access")
		}
		return true, true, nil
	}
	if catalog.HasSeparateSeries() {
		if s.opts.Cluster != nil {
			return false, false, errOptionInvalid("cannot open a standalone separate-series catalog in cluster mode")
		}
		return true, true, nil
	}
	if version != backend.VersionAbsent || !disk {
		return disk, false, nil
	}
	// A backend can implement the optional interface while declining to report native sizes.
	// Missing catalogs still report whether sizing is supported.
	_, known, err := backend.NativeSizeOf(ctx, be, key)
	if err != nil && !errors.Is(err, backend.ErrNotExist) {
		return false, false, errors.Wrap(err, "probe metric catalog sizing")
	}
	return known, known, nil
}

func (s *Storage) validateMetricIDBuild(ix *bucketindex.Index, version backend.Version, prefix string) error {
	assigned := ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs != 0
	short := s.Uses64BitMetricSeriesIDs()
	if version != backend.VersionAbsent {
		if assigned != short {
			return errors.Wrap(bucketindex.ErrCorrupt, "metric catalog and build-selected ID format disagree")
		}
		return nil
	}
	if !short || !s.opts.walEnabled() {
		return nil
	}
	found, err := dirHasSegments(filepath.Join(s.opts.WALDir, filepath.FromSlash(prefix)))
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "check WAL before initializing the metric catalog")
	}
	if found {
		return errors.Wrap(bucketindex.ErrCorrupt, "existing metric WAL has no 64-bit catalog")
	}
	return nil
}
