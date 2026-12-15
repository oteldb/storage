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
	// Term namespaces allocations from private writers. Shared catalogs use zero.
	Term uint64
}

func appendMetricSeriesRanges(dst []byte, ranges []MetricSeriesRange, private bool) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(ranges)))
	for _, r := range ranges {
		dst = binary.AppendUvarint(dst, uint64(len(r.Root)))
		dst = append(dst, r.Root...)
		dst = binary.AppendUvarint(dst, uint64(r.First))
		dst = binary.AppendUvarint(dst, uint64(r.Count))
		if private {
			dst = binary.AppendUvarint(dst, r.Term)
		}
	}
	return dst
}

func decodeMetricSeriesRanges(buf []byte, private bool) ([]MetricSeriesRange, []byte, error) {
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
		r := MetricSeriesRange{Root: string(rest[:size]), First: MetricSeriesRef(first), Count: uint32(count)}
		if private {
			term, tail, ok := readUvarint(next)
			if !ok || term == 0 {
				return nil, nil, errors.Wrap(ErrCorrupt, "invalid metric series allocation term")
			}
			r.Term, next = term, tail
		}
		ranges = append(ranges, r)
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
		if (ix.MetricSeriesRanges[0].Term == 0) != (r.Term == 0) ||
			r.Term != 0 && ix.MetricFeatures&MetricFeatureSharedSeries == 0 {
			return errors.Wrap(ErrCorrupt, "mixed metric allocation namespaces")
		}
	}
	byFirst := slices.Clone(ix.MetricSeriesRanges)
	slices.SortFunc(byFirst, func(a, b MetricSeriesRange) int {
		if n := cmp.Compare(a.Term, b.Term); n != 0 {
			return n
		}
		return cmp.Compare(a.First, b.First)
	})
	for i := 1; i < len(byFirst); i++ {
		prev := byFirst[i-1]
		if byFirst[i].Term == prev.Term && byFirst[i].First-prev.First < MetricSeriesRef(prev.Count) {
			return errors.Wrap(ErrCorrupt, "overlapping metric series ranges")
		}
	}
	return nil
}

// MergeMetricSeriesRanges preserves the allocation already published for each root.
func MergeMetricSeriesRanges(a, b []MetricSeriesRange) ([]MetricSeriesRange, error) {
	if len(b) == 0 || slices.Equal(a, b) {
		return a, nil
	}
	if len(a) == 0 {
		return b, nil
	}
	out := make([]MetricSeriesRange, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch strings.Compare(a[0].Root, b[0].Root) {
		case -1:
			out, a = append(out, a[0]), a[1:]
		case 1:
			out, b = append(out, b[0]), b[1:]
		default:
			if a[0] != b[0] {
				return nil, errors.Wrapf(ErrCorrupt, "conflicting metric series range for %q", a[0].Root)
			}
			out, a, b = append(out, a[0]), a[1:], b[1:]
		}
	}
	out = append(out, a...)
	return append(out, b...), nil
}

// SeriesDependencies returns active roots and retired dictionaries still addressed by references.
func (ix *Index) SeriesDependencies() []SeriesRoot {
	if len(ix.MetricSeriesRanges) == 0 {
		return ix.SeriesRoots
	}
	var retired []SeriesRoot
	for _, root := range ix.RetiredSeriesRoots {
		_, found := slices.BinarySearchFunc(ix.MetricSeriesRanges, root.Prefix, func(r MetricSeriesRange, prefix string) int {
			return strings.Compare(r.Root, prefix)
		})
		if found {
			retired = append(retired, root)
		}
	}
	return slices.Concat(ix.SeriesRoots, retired)
}
