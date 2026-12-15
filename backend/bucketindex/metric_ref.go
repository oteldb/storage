package bucketindex

import (
	"math"

	"github.com/go-faster/errors"
)

// MetricSeriesRef addresses an entry in an immutable metric descriptor dictionary.
// References have meaning only with that dictionary's namespace.
type MetricSeriesRef uint64

// ReserveMetricSeriesRefs advances a candidate index and returns the first reference in its range.
// The caller may use the range only after publishing this candidate by CAS under the owner term.
// A conflict requires allocating again from the winner's index.
func (ix *Index) ReserveMetricSeriesRefs(count uint64) (MetricSeriesRef, error) {
	if !ix.HasSeparateSeries() {
		return 0, errors.New("bucketindex: metric series references require shared descriptors")
	}
	if count == 0 || count > math.MaxUint64-uint64(ix.MetricRefHighWater) {
		return 0, errors.New("bucketindex: invalid metric series reference allocation")
	}
	first := ix.MetricRefHighWater + 1
	ix.MetricRefHighWater += MetricSeriesRef(count)
	return first, nil
}
