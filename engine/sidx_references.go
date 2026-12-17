package engine

import (
	"context"
	"encoding/binary"
	"slices"
	"sort"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

type compactSidxReader struct {
	run     *seriestable.Run
	binding compactSidxBinding
	release func()
}

type compactSidxRootsKey struct{}
type compactSidxRepairKey struct{}

type compactLookupHint struct {
	digest  [32]byte
	ordinal uint32
}

func withCompactSidxRoots(ctx context.Context, roots *seriesSnapshot) context.Context {
	if roots == nil {
		return ctx
	}
	return context.WithValue(ctx, compactSidxRootsKey{}, roots.roots)
}

func withCompactSidxRepair(ctx context.Context, repair func(context.Context, bucketindex.SeriesRoot) error) context.Context {
	if repair == nil {
		return ctx
	}
	return context.WithValue(ctx, compactSidxRepairKey{}, repair)
}

func loadPrimaryPagedIndex(
	ctx context.Context, b backend.Backend, prefix string, manifest block.Manifest,
) (*pagedIndex, error) {
	if !manifest.RequiresMetricReferences() {
		return loadPagedIndex(ctx, b, prefix, manifest.RowCount)
	}
	return loadCompactSidx(ctx, b, prefix, manifest.RowCount, manifest.RequiresMultipleMetricDictionaries())
}

func loadCompactSidx(
	ctx context.Context, b backend.Backend, prefix string, rows int, multi bool,
) (_ *pagedIndex, err error) {
	key := sidxKey(prefix)
	raw, err := backend.ReadUncached(ctx, b, key)
	if err != nil {
		return nil, err
	}
	data, n, bindings, err := readCompactSidx(raw, prefix, rows)
	if err != nil {
		return nil, err
	}
	if (len(bindings) > 1) != multi {
		return nil, errors.Wrap(errSidxCorrupt, "manifest and metric reference dictionaries disagree")
	}
	p := &pagedIndex{
		be: b, key: key, n: n, total: rows, singletons: n == rows, bounded: true,
		crc: [4]byte(raw[len(raw)-4:]), offset: int64(len(raw) - 4 - len(data)),
		compact: make([]*compactSidxReader, 0, len(bindings)),
	}
	defer func() {
		if err != nil {
			p.closeCompact()
		}
	}()
	for _, binding := range bindings {
		dictionary, err := openCompactSidxRun(ctx, b, binding)
		if err != nil {
			return nil, errors.Join(errSharedSeriesReference, err)
		}
		p.compact = append(p.compact, dictionary)
	}
	if err := p.validateCompactEntries(ctx, data); err != nil {
		return nil, err
	}
	return p, nil
}

func openCompactSidxRun(ctx context.Context, b backend.Backend, binding compactSidxBinding) (*compactSidxReader, error) {
	if roots, ok := ctx.Value(compactSidxRootsKey{}).([]*seriesRootHandle); ok {
		for _, handle := range roots {
			if handle.binding.Prefix == binding.root && handle.binding.ManifestDigest == binding.Digest {
				handle.acquire()
				return &compactSidxReader{run: handle.run, binding: binding, release: handle.release}, nil
			}
		}
	}
	run, err := seriestable.Open(ctx, b, binding.root, binding.Digest)
	if repair, ok := ctx.Value(compactSidxRepairKey{}).(func(context.Context, bucketindex.SeriesRoot) error); ok &&
		unavailableSeriesRoot(err) {
		root := bucketindex.SeriesRoot{Prefix: binding.root, ManifestDigest: binding.Digest}
		if repairErr := repair(ctx, root); repairErr != nil {
			return nil, errors.Join(err, repairErr)
		}
		run, err = seriestable.Open(ctx, b, binding.root, binding.Digest)
	}
	if err != nil {
		return nil, err
	}
	return &compactSidxReader{run: run, binding: binding, release: func() { _ = run.Close() }}, nil
}

func (p *pagedIndex) validateCompactEntries(ctx context.Context, data []byte) error {
	reader := p.compactResolver()
	defer func() { _ = reader.Close() }()
	ranged := p.n >= 2*indexPageEntries && backend.RangesNatively(ctx, p.be, p.key)
	if ranged {
		p.fences = make([]signal.SeriesID, (p.n+sparseIndexPageEntries-1)/sparseIndexPageEntries)
	}
	width := compactSidxWidth(p.singletons)
	var previous signal.SeriesID
	var lastStart int
	for i := range p.n {
		entry := data[i*width:][:width]
		id, err := reader.ID(ctx, bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(entry)))
		if err != nil {
			return errors.Join(errSharedSeriesReference, err)
		}
		if i == 0 {
			p.first = id
		} else if previous.Compare(id) >= 0 {
			return errors.Wrap(errSidxCorrupt, "metric references outside canonical order")
		}
		if ranged && i%sparseIndexPageEntries == 0 {
			p.fences[i/sparseIndexPageEntries] = id
		}
		start := i
		if !p.singletons {
			start = int(binary.BigEndian.Uint32(entry[compactSidxRefBytes:]))
		}
		if i == 0 && start != 0 || i > 0 && start <= lastStart || start >= p.total || start < 0 {
			return errors.Wrap(errSidxCorrupt, "metric reference row start")
		}
		p.maxRows = max(p.maxRows, start-lastStart)
		previous, lastStart = id, start
	}
	p.last = previous
	p.maxRows = max(p.maxRows, p.total-lastStart)
	return nil
}

type compactSidxResolver struct {
	dictionaries []*compactSidxReader
	readers      []*seriestable.ReferenceReader
}

func (p *pagedIndex) compactResolver() compactSidxResolver {
	return compactSidxResolver{dictionaries: p.compact, readers: make([]*seriestable.ReferenceReader, len(p.compact))}
}

//nolint:contextcheck // Each lazy dictionary reader is bound to the operation context.
func (s compactSidxResolver) ID(ctx context.Context, ref bucketindex.MetricSeriesRef) (signal.SeriesID, error) {
	i := 0
	if len(s.dictionaries) > 1 {
		i = sort.Search(len(s.dictionaries), func(i int) bool { return s.dictionaries[i].binding.First > ref }) - 1
	}
	if i < 0 {
		return signal.SeriesID{}, errors.Wrap(errSidxCorrupt, "unbound metric reference")
	}
	r := s.readers[i]
	if r == nil {
		var err error
		d := s.dictionaries[i]
		r, err = d.run.OpenReferences(ctx, d.binding.ReferenceRange)
		if err != nil {
			return signal.SeriesID{}, errors.Join(errSharedSeriesReference, err)
		}
		s.readers[i] = r
	}
	return r.ID(ref)
}

func (s compactSidxResolver) Close() error {
	var err error
	for _, r := range s.readers {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
	}
	return err
}

func (p *pagedIndex) expandCompactEntries(ctx context.Context, dst, data []byte) (_ []byte, err error) {
	reader := p.compactResolver()
	defer func() { err = errors.Join(err, reader.Close()) }()
	width := compactSidxWidth(p.singletons)
	count := len(data) / width
	dst = slices.Grow(dst, count*p.entryWidth())
	for i := range count {
		entry := data[i*width:][:width]
		id, err := reader.ID(ctx, bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(entry)))
		if err != nil {
			return nil, errors.Join(errSharedSeriesReference, err)
		}
		dst = binary.BigEndian.AppendUint64(dst, id.Hi)
		dst = binary.BigEndian.AppendUint64(dst, id.Lo)
		dst = append(dst, entry[compactSidxRefBytes:]...)
	}
	return dst, nil
}

func (p *pagedIndex) readCompactPage(ctx context.Context, dst []byte, start, n int) ([]byte, error) {
	raw, err := p.compactRawPage(ctx, start, n)
	if err != nil {
		return nil, err
	}
	return p.expandCompactEntries(ctx, dst, raw)
}

func (p *pagedIndex) compactRawPage(ctx context.Context, start, n int) ([]byte, error) {
	width := int64(compactSidxWidth(p.singletons))
	data, err := backend.ReadPageView(ctx, p.be, p.key, p.offset+int64(start)*width, int64(n)*width)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != int64(n)*width {
		return nil, errors.Wrap(errSidxCorrupt, "short metric reference index page")
	}
	return data, nil
}

func (p *pagedIndex) lookupCompactPosition(
	ctx context.Context, id signal.SeriesID, pageEntries int, cursor *sidxPositionCursor,
) (int, rowRange, bool, error) {
	if len(p.compact) > 1 {
		pageEntries = sparseIndexPageEntries
	}
	start, entries := 0, p.n
	if len(p.fences) != 0 {
		start = p.pageStart(id, pageEntries)
		if start < 0 {
			return 0, rowRange{}, false, nil
		}
		entries = min(pageEntries, p.n-start)
	}
	raw, err := p.compactPositionPage(ctx, start, entries, cursor)
	if err != nil {
		return 0, rowRange{}, false, err
	}
	var hint compactLookupHint
	if cursor != nil {
		hint = cursor.hint
	}
	k, err := p.compactReferencePosition(ctx, id, hint, raw[:entries*compactSidxWidth(p.singletons)])
	if err != nil || k < 0 {
		return 0, rowRange{}, false, err
	}
	if p.singletons {
		return start + k, rowRange{start: start + k, end: start + k + 1}, true, nil
	}
	width := compactSidxWidth(p.singletons)
	lo := int(binary.BigEndian.Uint32(raw[k*width+compactSidxRefBytes:]))
	hi := p.total
	if k+1 < len(raw)/width {
		hi = int(binary.BigEndian.Uint32(raw[(k+1)*width+compactSidxRefBytes:]))
	}
	if lo < 0 || lo >= hi || hi > p.total {
		return 0, rowRange{}, false, errors.Wrap(errSidxCorrupt, "metric reference page row bounds")
	}
	return start + k, rowRange{start: lo, end: hi}, true, nil
}

func (p *pagedIndex) compactReferencePosition(ctx context.Context, id signal.SeriesID, hint compactLookupHint, data []byte) (int, error) {
	width := compactSidxWidth(p.singletons)
	ordered := len(p.compact) == 1
	if hint.digest != ([32]byte{}) {
		for _, dictionary := range p.compact {
			if hint.digest == dictionary.binding.Digest && hint.ordinal < dictionary.binding.Count {
				ref := dictionary.binding.First + bucketindex.MetricSeriesRef(hint.ordinal)
				if i := findCompactRef(data, width, ref, ordered); i >= 0 {
					return i, nil
				}
			}
		}
	}
	for _, dictionary := range p.compact {
		if hint.digest == dictionary.binding.Digest && hint.ordinal < dictionary.binding.Count ||
			!dictionary.run.MayContainID(id) {
			continue
		}
		ref, found, err := dictionary.referenceOf(ctx, id)
		if err != nil {
			return -1, err
		}
		if !found {
			continue
		}
		if i := findCompactRef(data, width, ref, ordered); i >= 0 {
			return i, nil
		}
	}
	return -1, nil
}

func findCompactRef(data []byte, width int, ref bucketindex.MetricSeriesRef, ordered bool) int {
	count := len(data) / width
	at := func(i int) uint64 { return binary.BigEndian.Uint64(data[i*width:]) }
	if ordered {
		i := sort.Search(count, func(i int) bool { return at(i) >= uint64(ref) })
		if i != count && at(i) == uint64(ref) {
			return i
		}
		return -1
	}
	// Canonical ID order can interleave numeric ranges from different dictionaries.
	for i := range count {
		if at(i) == uint64(ref) {
			return i
		}
	}
	return -1
}

func (d *compactSidxReader) referenceOf(ctx context.Context, id signal.SeriesID) (ref bucketindex.MetricSeriesRef, found bool, err error) {
	reader, err := d.run.OpenReferences(ctx, d.binding.ReferenceRange)
	if err != nil {
		return 0, false, errors.Join(errSharedSeriesReference, err)
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	return reader.ReferenceOf(id)
}

func (p *pagedIndex) compactPositionPage(ctx context.Context, start, n int, cursor *sidxPositionCursor) ([]byte, error) {
	if !p.singletons {
		n = min(n+1, p.n-start)
	}
	if cursor != nil && cursor.index == p && cursor.start == start && len(cursor.data) == n*compactSidxWidth(p.singletons) {
		return cursor.data, nil
	}
	data, err := p.compactRawPage(ctx, start, n)
	if err != nil {
		return nil, err
	}
	if cursor != nil {
		cursor.index, cursor.start, cursor.data = p, start, data
	}
	return data, nil
}

func (p *pagedIndex) compactEntries(ctx context.Context) ([]byte, error) {
	budget := readbudget.From(ctx)
	bytes := int64(p.n) * int64(p.entryWidth())
	if err := budget.Reserve(bytes); err != nil {
		return nil, err
	}
	defer budget.Release(bytes)
	raw, err := backend.ReadView(ctx, p.be, p.key)
	if err != nil {
		return nil, err
	}
	entries, n, bindings, err := readCompactSidx(raw, strings.TrimSuffix(p.key, "/sidx"), p.total)
	if err != nil {
		return nil, err
	}
	if n != p.n || len(bindings) != len(p.compact) || [4]byte(raw[len(raw)-4:]) != p.crc {
		return nil, errors.Wrap(errSidxCorrupt, "metric reference reload mismatch")
	}
	for i, binding := range bindings {
		if binding != p.compact[i].binding {
			return nil, errors.Wrap(errSidxCorrupt, "metric reference reload binding")
		}
	}
	return p.expandCompactEntries(ctx, nil, entries)
}

func (p *pagedIndex) closeCompact() {
	for _, dictionary := range p.compact {
		dictionary.release()
	}
}
