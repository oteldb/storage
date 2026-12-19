package seriestable

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

// WriteAssigned writes sorted descriptors and postings with assigned metric IDs.
func WriteAssigned(ctx context.Context, be backend.Backend, prefix string, identities []seriesindex.MetricIdentity,
	cache *IDCache,
) (*Run, error) {
	if len(identities) == 0 {
		return nil, errors.New("seriestable: empty assigned dictionary")
	}
	w := block.NewStreamWriterTo(ctx, be, prefix, block.WithSizingStats(), block.WithAssignedMetricIDs())
	defer w.Abort()
	if err := w.AddColumn(block.Column{Name: IDColumn, Kind: block.KindInt64, Block: true}); err != nil {
		return nil, err
	}
	var ids [1024]int64
	for start := 0; start < len(identities); start += len(ids) {
		group := identities[start:min(start+len(ids), len(identities))]
		for i, entry := range group {
			ids[i] = int64(entry.ID ^ signal.MetricCollisionBit)
		}
		if err := w.AppendInt64(0, ids[:len(group)]); err != nil {
			return nil, err
		}
	}
	if err := block.WriteStreamPart(ctx, be, prefix, w); err != nil {
		return nil, err
	}
	digest, err := block.BindManifest(ctx, be, prefix)
	if err != nil {
		return nil, err
	}
	out, err := backend.CreateObjectDeferred(ctx, be, prefix+"/series-index")
	if err != nil {
		return nil, err
	}
	defer out.Abort()
	if err := seriesindex.WriteMetricDictionaryBound(out, identities, digest); err != nil {
		return nil, err
	}
	if err := out.Commit(ctx); err != nil {
		return nil, err
	}
	if err := backend.SyncPrefix(ctx, be, prefix); err != nil {
		return nil, err
	}
	return OpenWithIDCache(ctx, be, prefix, cache, digest)
}

// Assigned reports whether the run stores stable metric IDs.
func (r *Run) Assigned() bool { return r.metric != nil }

// CollisionHighWater reports the largest assigned collision ID in the run.
func (r *Run) CollisionHighWater() signal.MetricSeriesID {
	if !r.Assigned() {
		return 0
	}
	m := r.part.Manifest()
	maxID := signal.MetricSeriesID(m.MaxTime) ^ signal.MetricCollisionBit
	if maxID >= signal.MetricCollisionBit {
		return maxID
	}
	return 0
}

// MetricReader borrows an assigned dictionary while the caller pins this run.
func (r *Run) MetricReader(ctx context.Context) *seriesindex.MetricDictionaryReader {
	return r.metric.Reader(r.ReaderContext(ctx))
}

func openAssignedRun(ctx context.Context, be backend.Backend, prefix string, p *block.PartReader, cache *IDCache) (*Run, error) {
	m := p.Manifest()
	if m.Columns[0].Name != IDColumn || m.Columns[0].Kind != block.KindInt64 || !m.Columns[0].Const && !m.Columns[0].HasSizing {
		return nil, errors.Wrap(ErrCorrupt, "assigned ID column schema")
	}
	key := prefix + "/series-index"
	indexBytes, err := requireObject(ctx, be, key, 0)
	if err != nil {
		return nil, err
	}
	dict, err := seriesindex.OpenMetricDictionary(p.ReaderContext(ctx), be, key)
	if err != nil {
		return nil, err
	}
	idx, err := dict.PostingIndex()
	if err != nil {
		return nil, err
	}
	if uint64(idx.Count()) != uint64(m.RowCount) || idx.ParentDigest() != p.ManifestDigest() {
		return nil, errors.Wrap(ErrCorrupt, "assigned dictionary manifest binding")
	}
	r := &Run{part: p, index: idx, metric: dict, idCache: cache, storedBytes: m.DiskBytes + indexBytes}
	if bytes := dict.RadixBytes(); cache.reserveDirectory(bytes) {
		r.radixBytes = bytes
	}
	if err := r.validateAssigned(ctx); err != nil {
		return nil, err
	}
	if r.radixBytes != 0 {
		ready, err := dict.PrepareRadix(p.ReaderContext(ctx))
		if err != nil {
			r.removeCachedIDs()
			return nil, err
		}
		if !ready {
			cache.releaseDirectory(r.radixBytes)
			r.radixBytes = 0
		}
	}
	cache.publish(r)
	return r, nil
}

func (r *Run) validateAssigned(ctx context.Context) (err error) {
	const window = 64 << 10
	r.idFilter = r.idCache.reserveFilter(r.Count())
	ids := r.idCache.reserve(r)
	defer func() {
		if err != nil {
			r.removeCachedIDs()
		}
	}()
	reader := r.MetricReader(ctx)
	reader.StreamPages()
	n := buildbudget.Mul(5, r.MaxPageBytes())
	budget := readbudget.From(ctx)
	if err := budget.Reserve(n); err != nil {
		return err
	}
	defer budget.Release(n)

	var previous signal.MetricSeriesID
	err = r.visitAssignedColumn(ctx, window, func(ref uint32, value int64) error {
		id := signal.MetricSeriesID(value) ^ signal.MetricCollisionBit
		entry, err := reader.IdentityAt(ref)
		if err != nil {
			return err
		}
		if id <= previous || entry.ID != id ||
			id < signal.MetricCollisionBit && id != signal.MetricFingerprint(entry.Descriptor) {
			return errors.Wrap(ErrCorrupt, "assigned ID column and dictionary disagree")
		}
		previous = id
		r.maxCanonicalBytes = max(r.maxCanonicalBytes, int64(len(entry.Descriptor)))
		if r.idFilter != nil {
			r.idFilter.add(uint64(id))
		}
		if ids != nil {
			ids.assigned[ref] = id
		}
		return nil
	})
	if err == nil && previous != signal.MetricSeriesID(r.part.Manifest().MaxTime)^signal.MetricCollisionBit {
		return errors.Wrap(ErrCorrupt, "assigned ID bound disagrees with column")
	}
	return err
}

func (r *Run) visitAssignedColumn(ctx context.Context, window int64, visit func(uint32, int64) error) error {
	desc, _ := r.part.ColumnDescByName(IDColumn)
	if desc.Const && r.Count() == 1 {
		return visit(0, desc.ConstInt64)
	}
	resident, opening, bounded := r.part.ScanBound(ctx, IDColumn, window)
	if !bounded {
		return errors.Wrap(ErrCorrupt, "unbounded assigned metric ID column")
	}
	reserved := buildbudget.Add(resident, opening)
	budget := readbudget.From(ctx)
	if err := budget.Reserve(reserved); err != nil {
		return err
	}
	defer budget.Release(reserved)
	column, err := r.part.OpenColumnScan(ctx, IDColumn, window)
	if err != nil {
		return err
	}
	defer func() { _ = column.Close() }()
	var values []int64
	var ref uint32
	for i := range column.NumBlocks() {
		values, err = column.DecodeInt64Into(i, values[:0])
		if err != nil {
			return err
		}
		for _, value := range values {
			if err := visit(ref, value); err != nil {
				return err
			}
			ref++
		}
	}
	if ref != r.Count() {
		return errors.Wrap(ErrCorrupt, "assigned ID count")
	}
	return nil
}
