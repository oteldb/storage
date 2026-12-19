package seriestable

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

// Reader owns bounded page scratch for one operation. It is not concurrent-safe.
type Reader struct {
	ids       *cachedIDs
	run       *Run
	ctx       context.Context //nolint:containedctx // Reader owns operation-local I/O and scratch.
	raw       *seriesindex.RawReader
	metric    *seriesindex.MetricDictionaryReader
	budget    *readbudget.Budget
	bytes     int64
	streaming bool
}

// NewReader reserves scratch and pins the run until Close.
func (r *Run) NewReader(ctx context.Context) (*Reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := 2*r.MaxPageBytes() + 4096
	budget := readbudget.From(ctx)
	if err := budget.Reserve(n); err != nil {
		return nil, err
	}
	if err := r.acquire(); err != nil {
		budget.Release(n)
		return nil, err
	}
	return &Reader{run: r, ctx: ctx, budget: budget, bytes: n, ids: r.idCache.acquire(r)}, nil
}

// LookupRaw returns a borrowed descriptor, valid until the next lookup or Close.
func (r *Reader) LookupRaw(id signal.SeriesID) ([]byte, bool, error) {
	if r.run == nil {
		return nil, false, ErrClosed
	}
	if err := r.ctx.Err(); err != nil {
		return nil, false, err
	}
	if filter := r.run.idFilter; filter != nil && !filter.mayContain(id.Lo) {
		return nil, false, nil
	}
	if r.run.Assigned() {
		if id.Hi != 0 {
			return nil, false, nil
		}
		return r.metricReader().Descriptor(signal.MetricSeriesID(id.Lo))
	}
	var ref int
	var found bool
	var raw []byte
	var meta seriesindex.Metadata
	var err error
	if r.ids != nil {
		ref, found = slices.BinarySearchFunc(r.ids.ids, id, signal.SeriesID.Compare)
		if !found {
			return nil, false, nil
		}
		raw, meta, err = r.rawReader().LookupOrdinal(id, uint32(ref))
	} else {
		raw, meta, found, err = r.rawReader().Lookup(id)
	}
	if err != nil {
		return nil, false, err
	}
	if found && meta != (seriesindex.Metadata{}) {
		return nil, false, errors.Wrap(ErrCorrupt, "descriptor sample metadata")
	}
	return raw, found, nil
}

// HasID uses the validated ID array for exact membership when it is retained.
func (r *Reader) HasID(id signal.SeriesID) (bool, error) {
	if r.run != nil && r.run.Assigned() && r.ids == nil {
		_, found, err := r.LookupRaw(id)
		return found, err
	}
	_, found, err := r.ordinalOf(id)
	return found, err
}

// IDs returns a sorted ID cursor valid while this reader pins the immutable run.
func (r *Reader) IDs(ctx context.Context) postings.Postings {
	if r.ids != nil && !r.run.Assigned() {
		return postings.FromSlice(r.ids.ids)
	}
	return r.run.index.IDs(r.run.ReaderContext(ctx))
}

// LookupOrdinal reads a descriptor at a known position and checks its full ID.
func (r *Reader) LookupOrdinal(id signal.SeriesID, ordinal uint32) ([]byte, error) {
	if r.run == nil {
		return nil, ErrClosed
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.run.Assigned() {
		entry, err := r.metricReader().IdentityAt(ordinal)
		if err != nil {
			return nil, err
		}
		if id.Hi != 0 || uint64(entry.ID) != id.Lo {
			return nil, errors.Wrap(ErrCorrupt, "assigned descriptor ordinal mismatch")
		}
		return entry.Descriptor, nil
	}
	raw, meta, err := r.rawReader().LookupOrdinal(id, ordinal)
	if err == nil && meta != (seriesindex.Metadata{}) {
		err = errors.Wrap(ErrCorrupt, "descriptor sample metadata")
	}
	return raw, err
}

// Close releases owned scratch and its run pin.
func (r *Reader) Close() error {
	if r == nil || r.run == nil {
		return nil
	}
	r.run.idCache.release(r.ids)
	r.ids = nil
	r.run.release()
	r.budget.Release(r.bytes)
	r.run, r.raw, r.metric, r.ctx = nil, nil, nil, nil
	return nil
}

// Iterator yields sorted canonical IDs and borrowed descriptors until Close.
type Iterator struct {
	run    *Run
	ids    *cachedIDs
	refs   postings.Postings
	cursor *seriesindex.SeriesCursor
	metric *seriesindex.MetricMatches
	budget *readbudget.Budget
	bytes  int64
	id     signal.SeriesID
	raw    []byte
	err    error
	ctx    context.Context //nolint:containedctx // Iterator owns operation-local I/O and scratch.
}

// Iterate walks every descriptor in canonical-ID order.
func (r *Run) Iterate(ctx context.Context) (*Iterator, error) { return r.Resolve(ctx, nil) }

// Resolve yields canonical identities selected by typed label predicates.
func (r *Run) Resolve(ctx context.Context, matchers []fetch.Matcher) (*Iterator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.Assigned() {
		if err := r.acquire(); err != nil {
			return nil, err
		}
		ctx = r.ReaderContext(ctx)
		ids := r.idCache.acquire(r)
		matches, err := r.metric.ResolveWithOrdinals(ctx, matchers, ids.assignedIDs())
		if err != nil {
			r.idCache.release(ids)
			r.release()
			return nil, err
		}
		return &Iterator{run: r, ids: ids, metric: matches, ctx: ctx}, nil
	}
	count := int64(max(len(matchers), 1))
	n := (count+3)*r.MaxPageBytes() + count*((int64(r.Count())+63)/64)*8 + 4096
	budget := readbudget.From(ctx)
	if err := budget.Reserve(n); err != nil {
		return nil, err
	}
	if err := r.acquire(); err != nil {
		budget.Release(n)
		return nil, err
	}
	ctx = r.ReaderContext(ctx)
	refs, err := r.index.Resolve(ctx, matchers)
	if err != nil {
		r.release()
		budget.Release(n)
		return nil, err
	}
	return &Iterator{run: r, refs: refs, cursor: r.index.SeriesCursor(ctx), budget: budget, bytes: n, ctx: ctx}, nil
}

// Resolve creates an independently owned iterator using this operation's context.
func (r *Reader) Resolve(matchers []fetch.Matcher) (*Iterator, error) {
	if r.run == nil {
		return nil, ErrClosed
	}
	return r.run.Resolve(r.ctx, matchers)
}

// Next advances the cursor; Raw expires at every call.
func (it *Iterator) Next() bool {
	it.raw = nil
	if it.run == nil || it.err != nil {
		return false
	}
	if it.err = it.ctx.Err(); it.err != nil {
		return false
	}
	if it.metric != nil {
		if !it.metric.Next() {
			it.err = it.metric.Err()
			return false
		}
		entry := it.metric.At()
		it.id, it.raw = signal.SeriesID{Lo: uint64(entry.ID)}, entry.Descriptor
		return true
	}
	if !it.refs.Next() {
		it.err = it.refs.Err()
		return false
	}
	ref := it.refs.At()
	if ref.Hi != 0 || ref.Lo >= uint64(it.run.Count()) {
		it.err = errors.Wrap(ErrCorrupt, "descriptor reference")
		return false
	}
	var meta seriesindex.Metadata
	it.id, it.raw, meta, it.err = it.cursor.At(uint32(ref.Lo))
	if it.err == nil && meta != (seriesindex.Metadata{}) {
		it.err = errors.Wrap(ErrCorrupt, "descriptor sample metadata")
	}
	return it.err == nil
}

// ID returns the current canonical identity hash.
func (it *Iterator) ID() signal.SeriesID { return it.id }

// Ordinal returns the current descriptor's position in this immutable run.
func (it *Iterator) Ordinal() uint32 {
	if it.metric != nil {
		return it.metric.Ordinal()
	}
	return uint32(it.refs.At().Lo)
}

// Raw returns a descriptor borrowed until the next Next or Close.
func (it *Iterator) Raw() []byte { return it.raw }

// Err reports the iteration error.
func (it *Iterator) Err() error { return it.err }

// Close releases scratch and the run pin.
func (it *Iterator) Close() error {
	if it == nil || it.run == nil {
		return nil
	}
	it.run.idCache.release(it.ids)
	it.ids = nil
	it.run.release()
	var err error
	if it.metric != nil {
		err = it.metric.Close()
	} else {
		it.budget.Release(it.bytes)
	}
	it.run, it.refs, it.cursor, it.metric, it.raw, it.ctx = nil, nil, nil, nil, nil, nil
	return err
}

// StreamPages uses operation-local page buffers for ordered descriptor access.
func (r *Reader) StreamPages() {
	r.streaming = true
	if r.metric != nil {
		r.metric.StreamPages()
	}
	if r.raw != nil {
		r.raw.StreamPages()
	}
}

func (r *Reader) ordinalOf(id signal.SeriesID) (uint32, bool, error) {
	if r.run == nil {
		return 0, false, ErrClosed
	}
	if err := r.ctx.Err(); err != nil {
		return 0, false, err
	}
	if filter := r.run.idFilter; filter != nil && !filter.mayContain(id.Lo) {
		return 0, false, nil
	}
	if r.ids != nil {
		if r.run.Assigned() {
			ordinal, found := r.ids.assignedOrdinal(id)
			return ordinal, found, nil
		}
		ordinal, found := slices.BinarySearchFunc(r.ids.ids, id, signal.SeriesID.Compare)
		return uint32(ordinal), found, nil
	}
	return r.rawReader().OrdinalOf(id)
}

func (r *Reader) rawReader() *seriesindex.RawReader {
	if r.raw == nil {
		r.ctx = r.run.ReaderContext(r.ctx)
		r.raw = r.run.index.RawReader(r.ctx)
		if r.streaming {
			r.raw.StreamPages()
		}
	}
	return r.raw
}

func (r *Reader) metricReader() *seriesindex.MetricDictionaryReader {
	if r.metric == nil {
		r.metric = r.run.MetricReader(r.ctx)
		r.metric.UseOrdinals(r.ids.assignedIDs())
		if r.streaming {
			r.metric.StreamPages()
		}
	}
	return r.metric
}
