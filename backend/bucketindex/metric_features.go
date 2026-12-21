package bucketindex

import (
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

// MetricFeature fences readers that predate a metric format.
type MetricFeature uint64

const (
	// MetricFeaturePackedWAL allows packed references in the standalone metric WAL.
	MetricFeaturePackedWAL MetricFeature = 1 << iota
	metricFeatureCompactMetadata

	// MetricFeatureSharedSeries records the layout before a clustered catalog publishes any samples.
	MetricFeatureSharedSeries MetricFeature = 1 << iota
	metricFeatureRefHighWater
	// MetricFeatureCompactReferenceWAL allows 64-bit descriptor coordinates in the standalone WAL.
	MetricFeatureCompactReferenceWAL
	// MetricFeatureAssignedIDs enables the stable metric dictionary and WAL format.
	MetricFeatureAssignedIDs
	// MetricFeatureAssignedWALReuse allows recovery from the catalog or an earlier segment in the WAL epoch.
	MetricFeatureAssignedWALReuse
	// MetricFeaturePrivateCatalogWAL requires descriptor repair before replay on private storage.
	MetricFeaturePrivateCatalogWAL

	knownMetricFeatures = MetricFeaturePackedWAL | MetricFeatureSharedSeries | metricFeatureRefHighWater |
		MetricFeatureCompactReferenceWAL | MetricFeatureAssignedIDs | MetricFeatureAssignedWALReuse |
		MetricFeaturePrivateCatalogWAL
)

// HasSeparateSeries reports whether this catalog uses shared metric descriptors.
func (ix *Index) HasSeparateSeries() bool {
	return ix.MetricFeatures&(MetricFeatureSharedSeries|MetricFeatureAssignedIDs) != 0 || ix.CompactMetricMetadata ||
		len(ix.SeriesRoots) > 0 || len(ix.RetiredSeriesRoots) > 0
}

func appendMetricFeatures(dst []byte, ix *Index) []byte {
	flags := ix.MetricFeatures
	if ix.CompactMetricMetadata {
		flags |= metricFeatureCompactMetadata
	}
	if ix.MetricRefHighWater != 0 {
		flags |= metricFeatureRefHighWater
	}
	dst = binary.AppendUvarint(dst, uint64(flags))
	if flags&metricFeatureRefHighWater != 0 {
		dst = binary.AppendUvarint(dst, uint64(ix.MetricRefHighWater))
	}
	if flags&MetricFeatureAssignedIDs != 0 {
		dst = binary.AppendUvarint(dst, uint64(ix.MetricCollisionHighWater))
	}
	return dst
}

func decodeMetricFeatures(ix *Index, buf []byte) ([]byte, error) {
	flags, rest, ok := readUvarint(buf)
	if !ok || MetricFeature(flags)&knownMetricFeatures == 0 {
		return nil, errors.Wrap(ErrCorrupt, "invalid metric feature flags")
	}
	ix.CompactMetricMetadata = MetricFeature(flags)&metricFeatureCompactMetadata != 0
	ix.MetricFeatures = MetricFeature(flags) &^ (metricFeatureCompactMetadata | metricFeatureRefHighWater)
	if MetricFeature(flags)&metricFeatureRefHighWater != 0 {
		mark, remaining, valid := readUvarint(rest)
		if !valid || mark == 0 {
			return nil, errors.Wrap(ErrCorrupt, "invalid metric series reference high-water mark")
		}
		ix.MetricRefHighWater, rest = MetricSeriesRef(mark), remaining
	}
	if MetricFeature(flags)&MetricFeatureAssignedIDs != 0 {
		mark, remaining, valid := readUvarint(rest)
		if !valid {
			return nil, errors.Wrap(ErrCorrupt, "invalid metric collision high-water mark")
		}
		ix.MetricCollisionHighWater, rest = signal.MetricSeriesID(mark), remaining
	}
	return rest, nil
}

func validateMetricFeatures(ix *Index) error {
	if ix.MetricFeatures&^(knownMetricFeatures&^metricFeatureRefHighWater) != 0 {
		return errors.Wrap(ErrCorrupt, "unsupported metric feature flags")
	}
	if ix.MetricFeatures&MetricFeatureSharedSeries != 0 && (ix.CompactMetricMetadata || ix.MetricFeatures&MetricFeaturePackedWAL != 0) {
		return errors.Wrap(ErrCorrupt, "shared cluster catalog has standalone metric features")
	}
	if ix.MetricFeatures&MetricFeaturePackedWAL != 0 && !ix.CompactMetricMetadata {
		return errors.Wrap(ErrCorrupt, "packed WAL requires compact metric metadata")
	}
	if ix.MetricFeatures&MetricFeatureCompactReferenceWAL != 0 && ix.MetricFeatures&MetricFeaturePackedWAL == 0 {
		return errors.Wrap(ErrCorrupt, "compact reference WAL requires packed WAL")
	}
	if ix.MetricRefHighWater != 0 && !ix.HasSeparateSeries() {
		return errors.Wrap(ErrCorrupt, "metric series references require shared descriptors")
	}
	return validateAssignedMetricIDs(ix)
}

func validateAssignedMetricIDs(ix *Index) error {
	assigned := ix.MetricFeatures&MetricFeatureAssignedIDs != 0
	if ix.MetricFeatures&MetricFeatureAssignedWALReuse != 0 && !assigned {
		return errors.Wrap(ErrCorrupt, "assigned WAL reuse requires assigned metric IDs")
	}
	const privateRequired = MetricFeatureSharedSeries | MetricFeatureAssignedWALReuse
	if ix.MetricFeatures&MetricFeaturePrivateCatalogWAL != 0 && ix.MetricFeatures&privateRequired != privateRequired {
		return errors.Wrap(ErrCorrupt, "private catalog WAL requires clustered assigned WAL reuse")
	}
	if ix.MetricCollisionHighWater != 0 && (!assigned || ix.MetricCollisionHighWater < signal.MetricCollisionBit) {
		return errors.Wrap(ErrCorrupt, "invalid metric collision high-water mark")
	}
	if assigned && (ix.CompactMetricMetadata || ix.MetricRefHighWater != 0 || len(ix.MetricSeriesRanges) != 0 ||
		ix.MetricFeatures&(MetricFeaturePackedWAL|MetricFeatureCompactReferenceWAL) != 0) {
		return errors.Wrap(ErrCorrupt, "assigned metric IDs require their own layout")
	}
	return nil
}
