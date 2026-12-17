package seriestable

import (
	"context"
	"sync"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/readbudget"
)

// ErrCorrupt identifies an invalid metadata run.
var ErrCorrupt = errors.Wrap(seriesindex.ErrCorrupt, "series table")

// ErrClosed rejects new operations after a run is retired.
var ErrClosed = errors.New("seriestable: closed run")

// Run retains immutable metadata only. The engine owns catalog and object reclamation.
type Run struct {
	idBackend         backend.Backend
	idKey             string
	maxCanonicalBytes int64
	storedBytes       int64
	radixBytes        int64
	idCache           *IDCache
	idFilter          *idRoutingFilter
	part              *block.PartReader
	index             *seriesindex.Index
	metric            *seriesindex.MetricDictionary
	mu                sync.Mutex
	refs              int
	closed            bool
}

// Open validates a run and optionally checks its catalog-bound manifest digest.
func Open(ctx context.Context, be backend.Backend, prefix string, expected ...[32]byte) (*Run, error) {
	return OpenWithIDCache(ctx, be, prefix, nil, expected...)
}

// OpenWithIDCache retains validated IDs within cache's separate memory budget.
func OpenWithIDCache(ctx context.Context, be backend.Backend, prefix string, cache *IDCache, expected ...[32]byte) (*Run, error) {
	return openRun(ctx, be, prefix, cache, 0, expected...)
}

// A positive writtenMax comes from the writer of this private prefix.
func openRun(ctx context.Context, be backend.Backend, prefix string, cache *IDCache, writtenMax int64,
	expected ...[32]byte,
) (_ *Run, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	budget := readbudget.From(ctx)
	if err := budget.Reserve(512 << 10); err != nil {
		return nil, err
	}
	defer budget.Release(512 << 10)
	if len(expected) > 1 {
		return nil, errors.New("seriestable: multiple expected digests")
	}
	if _, err := requireObject(ctx, be, prefix+"/manifest", 4<<10); err != nil {
		return nil, err
	}
	p, err := block.OpenPart(ctx, be, prefix)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = p.Close()
		}
	}()
	m := p.Manifest()
	if len(m.Columns) != 1 || m.RowCount <= 0 || m.Rollup != nil || m.BindingNonce == ([16]byte{}) {
		return nil, errors.Wrap(ErrCorrupt, "metadata manifest schema")
	}
	if len(expected) == 1 && expected[0] != p.ManifestDigest() {
		return nil, errors.Wrap(ErrCorrupt, "catalog manifest digest")
	}
	if m.RequiresAssignedMetricIDs() {
		return openAssignedRun(ctx, be, prefix, p, cache)
	}
	if m.MinTime != 0 || m.MaxTime != 0 {
		return nil, errors.Wrap(ErrCorrupt, "metadata manifest time range")
	}

	c := m.Columns[0]
	if c.Name != IDColumn || c.Kind != block.KindInt128 || c.Codec != chunk.CodecID128 || c.Compress != compress.AlgorithmNone ||
		c.Const || c.Blocked || !c.Checked || !c.HasSizing {
		return nil, errors.Wrap(ErrCorrupt, "metadata ID column schema")
	}
	indexBytes, err := requireObject(ctx, be, prefix+"/series-index", 0)
	if err != nil {
		return nil, err
	}
	idx, err := seriesindex.Open(p.ReaderContext(ctx), be, prefix+"/series-index")
	if err != nil {
		return nil, err
	}
	if uint64(idx.Count()) != uint64(m.RowCount) || idx.ParentDigest() != p.ManifestDigest() {
		return nil, errors.Wrap(ErrCorrupt, "index manifest binding")
	}
	r := &Run{part: p, index: idx, idCache: cache, storedBytes: m.DiskBytes + indexBytes,
		idBackend: be, idKey: prefix + "/c/0"}
	if err := r.validate(ctx, be, r.idKey, c, writtenMax); err != nil {
		return nil, err
	}
	return r, nil
}

func requireObject(ctx context.Context, be backend.Backend, key string, limit int64) (int64, error) {
	n, known, err := backend.NativeSizeOf(ctx, be, key)
	if err != nil {
		return 0, err
	}
	if !known || !backend.RangesNatively(ctx, be, key) {
		return 0, errors.Wrap(readbudget.ErrExceeded, "series table requires native sizes and ranged reads")
	}
	if n <= 0 || limit > 0 && n > limit {
		return 0, errors.Wrap(ErrCorrupt, "object size")
	}
	return n, nil
}

// Count is descriptor cardinality, not active sample cardinality.
func (r *Run) Count() uint32 { return r.index.Count() }

// StoredBytes reports the size of the ID part and descriptor index.
func (r *Run) StoredBytes() int64 { return r.storedBytes }

// MaxCanonicalBytes is the maximum canonical record size.
func (r *Run) MaxCanonicalBytes() int64 { return r.maxCanonicalBytes }

// PostingIndex exposes the immutable index while the caller pins the run.
func (r *Run) PostingIndex() *seriesindex.Index { return r.index }

// Digest is the catalog binding for this run.
func (r *Run) Digest() [32]byte { return r.part.ManifestDigest() }

// MaxPageBytes bounds one index cursor's scratch.
func (r *Run) MaxPageBytes() int64 { return r.index.MaxPageBytes() }

// ReaderContext binds reads to this run's retained immutable-file generation.
func (r *Run) ReaderContext(ctx context.Context) context.Context { return r.part.ReaderContext(ctx) }

// Close refuses new readers and retires retained handles after active operations finish.
func (r *Run) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	closePart := r.refs == 0
	r.mu.Unlock()
	if closePart {
		r.removeCachedIDs()
		return r.part.Close()
	}
	return nil
}

func (r *Run) acquire() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	r.refs++
	r.part.AcquireReaders()
	return nil
}

func (r *Run) release() {
	r.part.ReleaseReaders()
	r.mu.Lock()
	r.refs--
	closePart := r.closed && r.refs == 0
	r.mu.Unlock()
	if closePart {
		r.removeCachedIDs()
		_ = r.part.Close()
	}
}

func (r *Run) removeCachedIDs() {
	r.idCache.remove(r)
	r.idCache.releaseFilter(r.idFilter)
	r.idFilter = nil
	if r.radixBytes != 0 {
		r.metric.ReleaseRadix()
		r.idCache.releaseDirectory(r.radixBytes)
		r.radixBytes = 0
	}
}
