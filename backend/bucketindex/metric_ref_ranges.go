package bucketindex

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"strings"

	"github.com/go-faster/errors"
)

// MetricSeriesRange binds an allocation to a catalog root's manifest and canonical ID order.
type MetricSeriesRange struct {
	Root  string
	First MetricSeriesRef
	Count uint32
}

func appendMetricSeriesRanges(dst []byte, ranges []MetricSeriesRange) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(ranges)))
	for _, r := range ranges {
		dst = binary.AppendUvarint(dst, uint64(len(r.Root)))
		dst = append(dst, r.Root...)
		dst = binary.AppendUvarint(dst, uint64(r.First))
		dst = binary.AppendUvarint(dst, uint64(r.Count))
	}
	return dst
}

func decodeMetricSeriesRanges(buf []byte) ([]MetricSeriesRange, []byte, error) {
	n, buf, ok := readUvarint(buf)
	if !ok || n == 0 || n > uint64(len(buf)/4) {
		return nil, nil, errors.Wrap(ErrCorrupt, "invalid metric series range count")
	}
	ranges := make([]MetricSeriesRange, 0, n)
	for range n {
		size, rest, ok := readUvarint(buf)
		if !ok || size == 0 || size > uint64(len(rest)) {
			return nil, nil, errors.Wrap(ErrCorrupt, "invalid metric series range root")
		}
		first, restAfterFirst, ok := readUvarint(rest[size:])
		if !ok {
			return nil, nil, errors.Wrap(ErrCorrupt, "invalid metric series range start")
		}
		count, next, ok := readUvarint(restAfterFirst)
		if !ok || count > math.MaxUint32 {
			return nil, nil, errors.Wrap(ErrCorrupt, "invalid metric series range length")
		}
		ranges = append(ranges, MetricSeriesRange{Root: string(rest[:size]), First: MetricSeriesRef(first), Count: uint32(count)})
		buf = next
	}
	return ranges, buf, nil
}

func (ix *Index) validateMetricSeriesRanges() error {
	if len(ix.MetricSeriesRanges) == 0 {
		return nil
	}
	contains := func(roots []SeriesRoot, root string) bool {
		_, ok := slices.BinarySearchFunc(roots, root, func(binding SeriesRoot, key string) int {
			return strings.Compare(binding.Prefix, key)
		})
		return ok
	}
	for i, r := range ix.MetricSeriesRanges {
		if i > 0 && ix.MetricSeriesRanges[i-1].Root >= r.Root {
			return errors.Wrap(ErrCorrupt, "metric series range roots are not strictly sorted")
		}
		if r.First == 0 || r.Count == 0 || r.First > ix.MetricRefHighWater ||
			MetricSeriesRef(r.Count-1) > ix.MetricRefHighWater-r.First {
			return errors.Wrap(ErrCorrupt, "metric series range is outside the reserved references")
		}
		if !contains(ix.SeriesRoots, r.Root) && !contains(ix.RetiredSeriesRoots, r.Root) {
			return errors.Wrap(ErrCorrupt, "metric series range has no descriptor root")
		}
	}
	byFirst := slices.Clone(ix.MetricSeriesRanges)
	slices.SortFunc(byFirst, func(a, b MetricSeriesRange) int { return cmp.Compare(a.First, b.First) })
	for i := 1; i < len(byFirst); i++ {
		prev := byFirst[i-1]
		if byFirst[i].First-prev.First < MetricSeriesRef(prev.Count) {
			return errors.Wrap(ErrCorrupt, "overlapping metric series ranges")
		}
	}
	return nil
}
