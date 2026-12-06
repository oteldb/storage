package block

import (
	"context"
	"strconv"
	"strings"

	"github.com/oteldb/storage/backend"
)

// PartSizes is the on-backend size of a part's objects.
type PartSizes struct {
	Total int64
	// Columns is keyed by manifest column index. A constant-collapsed column has no object, so no entry.
	Columns map[int]int64
	// Other is every non-column object (manifest, marks, and whatever indexes the engine writes
	// alongside), keyed by its name under the part prefix.
	Other map[string]int64
}

// PartObjectSizes sizes every object under the part at prefix, using the [backend.Sizer] fast path
// when available. A nil backend has no objects.
func PartObjectSizes(ctx context.Context, b backend.Backend, prefix string) (PartSizes, error) {
	out := PartSizes{Columns: map[int]int64{}, Other: map[string]int64{}}
	total, err := sumPartObjectSizes(ctx, b, prefix, func(name string, n int64) {
		if i, ok := columnIndex(name); ok {
			out.Columns[i] += n
		} else {
			out.Other[name] += n
		}
	})
	out.Total = total
	return out, err
}

func sumPartObjectSizes(ctx context.Context, b backend.Backend, prefix string, collect func(name string, n int64)) (int64, error) {
	if b == nil {
		return 0, nil
	}

	dir := prefix + "/"

	keys, err := b.List(ctx, dir)
	if err != nil {
		return 0, err
	}

	var total int64
	for _, k := range keys {
		n, err := backend.SizeOf(ctx, b, k)
		if err != nil {
			return total, err
		}

		total += n
		if collect != nil {
			collect(strings.TrimPrefix(k, dir), n)
		}
	}

	return total, nil
}

// StoredPart contains a part's upper time bound and the size of all its stored objects.
type StoredPart struct {
	MaxTime int64
	Bytes   int64
}

type storedPartSize struct {
	revision uint64
	bytes    int64
}

// StoredBytes reuses the total size of the part objects for this reader and revision.
// Changing the revision invalidates the measurement after an in-place storage conversion.
func (r *PartReader) StoredBytes(ctx context.Context, revision uint64) (int64, error) {
	cached := r.storedSize.Load()
	if cached != nil && cached.revision == revision {
		return cached.bytes, nil
	}
	bytes, err := sumPartObjectSizes(ctx, r.b, r.prefix, nil)
	if err != nil {
		return 0, err
	}
	if bytes <= 0 && r.b != nil {
		return 0, backend.ErrNotExist
	}
	r.storedSize.CompareAndSwap(cached, &storedPartSize{revision: revision, bytes: bytes})
	return bytes, nil
}

// columnIndex parses the "c/{i}" name [columnKey] gives column i.
func columnIndex(name string) (int, bool) {
	s, ok := strings.CutPrefix(name, "c/")
	if !ok {
		return 0, false
	}

	i, err := strconv.Atoi(s)
	if err != nil || i < 0 || strconv.Itoa(i) != s {
		return 0, false
	}

	return i, true
}
