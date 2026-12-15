package engine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

const (
	sidxReferenceVersion  byte = 4
	compactSidxRefBytes        = 8
	compactSidxWriteBytes      = compactSidxRefBytes + 4
)

type compactSidxBinding struct {
	seriestable.ReferenceRange

	root string
}

type compactSidxPlan struct {
	binding compactSidxBinding
	refs    []bucketindex.MetricSeriesRef
	handle  *seriesRootHandle
}

type compactSidxReader struct {
	run     *seriestable.Run
	binding compactSidxBinding
	release func()
}

type compactSidxRootsKey struct{}

func withCompactSidxRoots(ctx context.Context, roots *seriesSnapshot) context.Context {
	if roots == nil {
		return ctx
	}
	return context.WithValue(ctx, compactSidxRootsKey{}, roots.roots)
}

func (p *partStreamWriter) planCompactSidx(ctx context.Context) error {
	e := p.e
	if !p.indexOnly || !e.cfg.MetricSeriesReferences || p.sidecarWriterBytes == 0 && !p.bufferedOrdinalCoverage() ||
		uint64(p.rows) > math.MaxUint32 {
		return nil
	}
	e.mu.RLock()
	snapshot, ranges := e.seriesTable, e.metricSeriesRanges
	snapshot.acquire()
	e.mu.RUnlock()
	defer snapshot.release()
	if snapshot == nil || len(ranges) == 0 {
		return nil
	}
	for _, root := range snapshot.roots {
		i, found := slices.BinarySearchFunc(ranges, root.binding.Prefix, compareMetricSeriesRange)
		if !found || uint64(ranges[i].Count) < uint64(len(p.runs)) {
			continue
		}
		rng := ranges[i]
		binding := compactSidxBinding{root: rng.Root, ReferenceRange: seriestable.ReferenceRange{
			Digest: root.binding.ManifestDigest, First: rng.First, Count: rng.Count,
		}}
		// Compare against the smallest legacy entry before committing to a dictionary scan.
		width := compactSidxWidth(len(p.runs) == p.rows)
		bindingBytes := len(binding.root) + len(binding.Digest) + 3*binary.MaxVarintLen64
		if len(p.runs)*(sidxIDBytes-width) <= bindingBytes {
			continue
		}
		refs, err := p.refsInDictionary(ctx, root.run, binding)
		if err != nil {
			return err
		}
		if refs != nil {
			root.acquire()
			p.referencePlan = compactSidxPlan{binding: binding, refs: refs, handle: root}
			return nil
		}
	}
	return nil
}

func (p *partStreamWriter) refsInDictionary(
	ctx context.Context, run *seriestable.Run, binding compactSidxBinding,
) (_ []bucketindex.MetricSeriesRef, err error) {
	reader, err := run.OpenReferences(ctx, binding.ReferenceRange)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	first, ok, err := reader.ReferenceOf(u128ToID(p.runs[0].Value))
	if err != nil || !ok {
		return nil, err
	}
	if _, ok, err := reader.ReferenceOf(u128ToID(p.runs[len(p.runs)-1].Value)); err != nil || !ok {
		return nil, err
	}
	refs := make([]bucketindex.MetricSeriesRef, len(p.runs))
	refs[0] = first
	for i := 1; i < len(refs); i++ {
		ref, found, err := reader.ReferenceOf(u128ToID(p.runs[i].Value))
		if err != nil || !found {
			return nil, err
		}
		refs[i] = ref
	}
	return refs, nil
}

func appendCompactSidxHeader(dst []byte, n, rows int, binding compactSidxBinding) []byte {
	dst = binary.BigEndian.AppendUint32(dst, sidxMagic)
	dst = append(dst, sidxReferenceVersion)
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = binary.AppendUvarint(dst, uint64(rows))
	dst = binary.AppendUvarint(dst, uint64(len(binding.root)))
	dst = append(dst, binding.root...)
	dst = append(dst, binding.Digest[:]...)
	dst = binary.AppendUvarint(dst, uint64(binding.First))
	return binary.AppendUvarint(dst, uint64(binding.Count))
}

func (p *partStreamWriter) writeCompactSidx(ctx context.Context) ([4]byte, error) {
	var scratch [256]byte
	refs := p.referencePlan.refs
	header := appendCompactSidxHeader(scratch[:0], len(refs), p.rows, p.referencePlan.binding)
	singletons := len(refs) == p.rows
	start := 0
	entry := func(dst []byte, i int) []byte {
		dst = binary.BigEndian.AppendUint64(dst, uint64(refs[i]))
		if !singletons {
			dst = binary.BigEndian.AppendUint32(dst, uint32(start))
			start += p.runs[i].Count
		}
		return dst
	}
	be, key := p.e.cfg.Backend, sidxKey(p.prefix)
	if p.sidecarWriterBytes != 0 {
		return sidecar.WriteWithCRC(ctx, be, key, header, len(refs), compactSidxWriteBytes, entry)
	}
	data := slices.Grow(header, len(refs)*compactSidxWidth(singletons)+4)
	for i := range refs {
		data = entry(data, i)
	}
	data = binary.BigEndian.AppendUint32(data, crc32.Checksum(data, sidxCRC))
	return [4]byte(data[len(data)-4:]), backend.WriteDeferred(ctx, be, key, data)
}

func loadPrimaryPagedIndex(
	ctx context.Context, b backend.Backend, prefix string, manifest block.Manifest,
) (*pagedIndex, error) {
	if !manifest.RequiresMetricReferences() {
		return loadPagedIndex(ctx, b, prefix, manifest.RowCount)
	}
	return loadCompactSidx(ctx, b, prefix, manifest.RowCount)
}

func readCompactSidx(
	raw []byte, prefix string, rows int,
) ([]byte, int, compactSidxBinding, error) {
	var binding compactSidxBinding
	if len(raw) < 9 || binary.BigEndian.Uint32(raw) != sidxMagic || raw[4] != sidxReferenceVersion {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference index header")
	}
	data := raw[:len(raw)-4]
	if crc32.Checksum(data, sidxCRC) != binary.BigEndian.Uint32(raw[len(raw)-4:]) {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference index checksum")
	}
	data = data[5:]
	var numbers [3]uint64
	for i := range numbers {
		value, n := binary.Uvarint(data)
		if n <= 0 {
			return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference index counts")
		}
		numbers[i], data = value, data[n:]
	}
	n, total, rootLen := numbers[0], numbers[1], numbers[2]
	if n == 0 || total != uint64(rows) || total > math.MaxUint32 || n > total ||
		len(data) < len(binding.Digest) || rootLen > uint64(len(data)-len(binding.Digest)) {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference index geometry")
	}
	binding.root = string(data[:rootLen])
	parent := prefix[:strings.LastIndex(prefix, "/")+1]
	root, ok := strings.CutPrefix(binding.root, parent+"s-")
	if !ok || root == "" || strings.ContainsAny(root, "/\\\x00") {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference root scope")
	}
	data = data[rootLen:]
	copy(binding.Digest[:], data)
	data = data[len(binding.Digest):]
	first, width := binary.Uvarint(data)
	if width <= 0 {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference range start")
	}
	data = data[width:]
	count, width := binary.Uvarint(data)
	if width <= 0 || first == 0 || count == 0 || count > math.MaxUint32 || n > count {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference range length")
	}
	data = data[width:]
	binding.First, binding.Count = bucketindex.MetricSeriesRef(first), uint32(count)
	entryWidth := compactSidxWidth(n == total)
	if uint64(len(data)) != n*uint64(entryWidth) || n > uint64(maxInt/sidxEntryW) {
		return nil, 0, binding, errors.Wrap(errSidxCorrupt, "metric reference index size")
	}
	return data, int(n), binding, nil
}

func compactSidxWidth(singletons bool) int {
	if singletons {
		return compactSidxRefBytes
	}
	return compactSidxWriteBytes
}

func loadCompactSidx(ctx context.Context, b backend.Backend, prefix string, rows int) (_ *pagedIndex, err error) {
	key := sidxKey(prefix)
	raw, err := backend.ReadUncached(ctx, b, key)
	if err != nil {
		return nil, err
	}
	data, n, binding, err := readCompactSidx(raw, prefix, rows)
	if err != nil {
		return nil, err
	}
	dictionary, err := openCompactSidxRun(ctx, b, binding)
	if err != nil {
		return nil, errors.Join(errSharedSeriesReference, err)
	}
	defer func() {
		if err != nil {
			dictionary.release()
		}
	}()
	p := &pagedIndex{
		be: b, key: key, n: n, total: rows, singletons: n == rows, bounded: true,
		crc: [4]byte(raw[len(raw)-4:]), offset: int64(len(raw) - 4 - len(data)),
		compact: dictionary,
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
	if err != nil {
		return nil, err
	}
	return &compactSidxReader{run: run, binding: binding, release: func() { _ = run.Close() }}, nil
}

//nolint:contextcheck // The dictionary reader owns the context passed to its constructor.
func (p *pagedIndex) validateCompactEntries(ctx context.Context, data []byte) error {
	reader, err := p.openCompactDictionary(ctx)
	if err != nil {
		return err
	}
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
		id, err := reader.ID(bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(entry)))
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

func (p *pagedIndex) openCompactDictionary(ctx context.Context) (*seriestable.ReferenceReader, error) {
	r, err := p.compact.run.OpenReferences(ctx, p.compact.binding.ReferenceRange)
	if err != nil {
		return nil, errors.Join(errSharedSeriesReference, err)
	}
	return r, nil
}

//nolint:contextcheck // The dictionary reader owns the context passed to its constructor.
func (p *pagedIndex) expandCompactEntries(ctx context.Context, dst, data []byte) (_ []byte, err error) {
	reader, err := p.openCompactDictionary(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	width := compactSidxWidth(p.singletons)
	count := len(data) / width
	dst = slices.Grow(dst, count*p.entryWidth())
	for i := range count {
		entry := data[i*width:][:width]
		id, err := reader.ID(bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(entry)))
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
	dictionary, err := p.openCompactDictionary(ctx)
	if err != nil {
		return 0, rowRange{}, false, err
	}
	ref, found, err := dictionary.ReferenceOf(id)
	err = errors.Join(err, dictionary.Close())
	if err != nil || !found {
		return 0, rowRange{}, false, err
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
	width := compactSidxWidth(p.singletons)
	refAt := func(i int) bucketindex.MetricSeriesRef {
		return bucketindex.MetricSeriesRef(binary.BigEndian.Uint64(raw[i*width:]))
	}
	k := sort.Search(entries, func(i int) bool { return refAt(i) >= ref })
	if k == entries || refAt(k) != ref {
		return 0, rowRange{}, false, nil
	}
	if p.singletons {
		return start + k, rowRange{start: start + k, end: start + k + 1}, true, nil
	}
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
	entries, n, binding, err := readCompactSidx(raw, strings.TrimSuffix(p.key, "/sidx"), p.total)
	if err != nil {
		return nil, err
	}
	if n != p.n || binding != p.compact.binding || [4]byte(raw[len(raw)-4:]) != p.crc {
		return nil, errors.Wrap(errSidxCorrupt, "metric reference reload mismatch")
	}
	return p.expandCompactEntries(ctx, nil, entries)
}

func (p *pagedIndex) closeCompact() {
	if p.compact != nil {
		p.compact.release()
	}
}
