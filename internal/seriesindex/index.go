// Package seriesindex stores immutable per-part identities and typed-label postings.
package seriesindex

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const postingChunk = 1024

// Stats is an optional raw-series aggregate; it does not describe sampled representatives.
type Stats struct {
	Count         int64
	Sum, Min, Max float64
}

// Metadata carries the newest covered timestamp and optional exact aggregate.
type Metadata struct {
	Covered  int64
	Stats    Stats
	HasStats bool
}

type record struct {
	id   signal.SeriesID
	meta Metadata
}

type namePosting struct {
	refs      []uint32
	values    map[string]*valuePosting
	keyBytes  int
	nonString bool
}

type valuePosting struct {
	refs     []uint32
	keyBytes int
}

// Builder owns one output part's metadata. Callers include Bytes in their build admission.
type Builder struct {
	registry                         *series.Index
	borrowed                         *series.View
	borrowedRefs                     []uint32
	records                          []record
	names                            map[string]*namePosting
	bytes                            int64
	valueScratch                     []byte
	parentDigest                     [32]byte
	encodedRaw, encodedRecords       int64
	maxKeyBytes, maxCanonicalBytes   int
	mergedPostings                   *PostingMerge
	fallbackBytes                    int64
	mergeCanonicalBytes, mergeLabels int64
}

// NewBorrowedBuilder borrows a pinned registry view. Use AddBorrowed to append references.
func NewBorrowedBuilder(view series.View) Builder { return Builder{borrowed: &view} }

// Bytes bounds retained metadata and sorting/directory scratch during writing.
func (b *Builder) Bytes() int64 {
	n := b.bytes + memsize.Slice(b.borrowedRefs) + int64(cap(b.valueScratch))
	if b.registry != nil {
		n += b.registry.SizeBytes()
	}
	return 3*n + 512<<10 + b.fallbackBytes + b.mergedPostings.Bytes()
}

// EncodedBound bounds the whole buffered output, including repeated canonical identities.
func (b *Builder) EncodedBound() int64 {
	raw := buildbudget.Add(b.encodedRaw, 35)
	records := buildbudget.Add(b.encodedRecords, 1)
	return buildbudget.Add(buildbudget.Add(buildbudget.Mul(raw, 2), buildbudget.Mul(records, 45)), footerSize)
}

// StreamingDirectoryBytes prices the page keys, page records and final sparse directory.
// The caller separately prices page compression and the largest record.
func (b *Builder) StreamingDirectoryBytes() int64 {
	// Each pair of consecutive pages spans at least a target page in full-key
	// bytes. EncodedBound includes full keys before prefix compression.
	full := b.EncodedBound()
	pages := 2 + full/(pageSize/2)
	keys := min(full, buildbudget.Mul(pages, int64(max(b.maxKeyBytes, 17))))
	return buildbudget.Add(buildbudget.Mul(keys, 3),
		buildbudget.Mul(pages, 4*memsize.Of[pageInfo]()+directorySize))
}

// AddBorrowed appends an ordered reference into the borrowed view.
func (b *Builder) AddBorrowed(i int, meta Metadata) error {
	if b.borrowed == nil || i < 0 || i >= b.borrowed.Len() || uint64(i) > math.MaxUint32 {
		return errors.New("seriesindex: identity reference outside view")
	}
	view := *b.borrowed
	id := view.ID(i)
	if err := b.checkID(id); err != nil {
		return err
	}
	ref := b.appendRecord(id, meta, view.CanonicalBytes(i))
	b.borrowedRefs = append(b.borrowedRefs, uint32(i))
	b.addViewLabels(view, i, ref)
	return nil
}

// ID returns the canonical ID of the ordered output reference i.
func (b *Builder) ID(i int) signal.SeriesID { return b.records[i].id }

// MaxCanonicalBytes returns the largest descriptor emitted by the builder.
func (b *Builder) MaxCanonicalBytes() int { return b.maxCanonicalBytes }

// BindParent binds the index to the raw parent manifest digest.
func (b *Builder) BindParent(digest [32]byte) { b.parentDigest = digest }

// Count returns the number of appended identities.
func (b *Builder) Count() int { return len(b.records) }

// Entry materializes one identity, reusing the caller's attribute headers.
func (b *Builder) Entry(i int, attrs signal.Attributes) series.Entry {
	if b.borrowed != nil {
		return series.Entry{ID: b.records[i].id, Series: b.borrowed.At(int(b.borrowedRefs[i]), attrs)}
	}
	return series.Entry{ID: b.records[i].id, Series: b.registry.View().At(i, attrs)}
}

// View borrows the builder's compact identities in canonical-ID order.
func (b *Builder) View() series.View {
	if b.registry == nil {
		return series.View{}
	}
	return b.registry.View()
}

// Add appends a new canonical identity in strictly increasing ID order.
func (b *Builder) Add(id signal.SeriesID, s signal.Series, meta Metadata) error {
	if err := b.checkID(id); err != nil {
		return err
	}
	if b.registry == nil {
		b.registry = series.New()
	}
	canonicalBytes, ok := b.registry.AddChecked(id, s)
	if !ok {
		return errors.New("seriesindex: identity hash mismatch")
	}
	ref := b.appendRecord(id, meta, canonicalBytes)
	visitLabels(s, func(name []byte, value signal.Value) { b.addLabel(ref, name, value) })
	return nil
}

// AddView copies an identity from a validated compact registry without decoding point attributes.
func (b *Builder) AddView(view series.View, i int, meta Metadata) error {
	id := view.ID(i)
	if err := b.checkID(id); err != nil {
		return err
	}
	if b.registry == nil {
		b.registry = series.New()
	}
	b.registry.AddView(view, i)
	ref := b.appendRecord(id, meta, view.CanonicalBytes(i))
	b.addViewLabels(view, i, ref)
	return nil
}

// MergePostings chooses immutable source postings for subsequent AddIdentity calls.
func (b *Builder) MergePostings(m *PostingMerge) { b.mergedPostings = m }

// AddIdentity appends a checked descriptor whose label memberships come from MergePostings.
func (b *Builder) AddIdentity(id signal.SeriesID, s signal.Series, meta Metadata) error {
	if b.mergedPostings == nil {
		return errors.New("seriesindex: no merge postings")
	}
	if err := b.checkID(id); err != nil {
		return err
	}
	if b.registry == nil {
		b.registry = series.New()
	}
	canonicalBytes, ok := b.registry.AddChecked(id, s)
	if !ok {
		return errors.New("seriesindex: identity hash mismatch")
	}
	b.appendRecord(id, meta, canonicalBytes)
	labels := len(s.Resource.Attributes) + len(s.Scope.Attributes) + len(s.Attributes)
	if len(s.Scope.Name) > 0 {
		labels++
	}
	if len(s.Scope.Version) > 0 {
		labels++
	}
	// Sparse fallback reserves keys, map entries and reference growth; source table records
	// bound distinct posting keys, while canonical bytes cover their escaped byte copies.
	b.mergeCanonicalBytes = buildbudget.Add(b.mergeCanonicalBytes, int64(canonicalBytes))
	b.mergeLabels = buildbudget.Add(b.mergeLabels, int64(labels))
	keys := min(b.mergeLabels, b.mergedPostings.postingRecords)
	postingBytes := buildbudget.Add(buildbudget.Mul(b.mergeLabels, 16), buildbudget.Mul(keys, 256))
	b.fallbackBytes = buildbudget.Add(buildbudget.Mul(b.mergeCanonicalBytes, 4), postingBytes)
	b.encodedRaw = buildbudget.Add(b.encodedRaw, int64(canonicalBytes)*6+int64(labels)*160)
	b.encodedRecords = buildbudget.Add(b.encodedRecords, int64(labels)*3)
	return nil
}

// UpdateMetadata replaces metadata for the last series, whose samples may span several runs.
func (b *Builder) UpdateMetadata(meta Metadata) {
	if len(b.records) > 0 {
		b.records[len(b.records)-1].meta = meta
	}
}

func visitLabels(s signal.Series, visit func([]byte, signal.Value)) {
	for _, kv := range s.Resource.Attributes {
		visit(kv.Key, kv.Value)
	}
	for _, kv := range s.Scope.Attributes {
		visit(kv.Key, kv.Value)
	}
	if len(s.Scope.Name) > 0 {
		visit([]byte(signal.LabelScopeName), signal.StringValue(s.Scope.Name))
	}
	if len(s.Scope.Version) > 0 {
		visit([]byte(signal.LabelScopeVersion), signal.StringValue(s.Scope.Version))
	}
	for _, kv := range s.Attributes {
		visit(kv.Key, kv.Value)
	}
}

func appendLabelKey(dst []byte, section byte, name []byte) []byte {
	return appendEscaped(append(dst, section), name)
}

func appendEscaped(dst, src []byte) []byte {
	for _, b := range src {
		dst = append(dst, b)
		if b == 0 {
			dst = append(dst, 255)
		}
	}
	return append(dst, 0, 0)
}

func decodeEscaped(dst, src []byte) ([]byte, int, error) {
	for i := 0; i < len(src); i++ {
		if src[i] != 0 {
			dst = append(dst, src[i])
			continue
		}
		if i+1 == len(src) {
			break
		}
		i++
		switch src[i] {
		case 0:
			return dst, i + 1, nil
		case 255:
			dst = append(dst, 0)
		default:
			return nil, 0, errors.Wrap(ErrCorrupt, "escaped label")
		}
	}
	return nil, 0, errors.Wrap(ErrCorrupt, "unterminated label")
}

func idKey(id signal.SeriesID) []byte {
	key := binary.BigEndian.AppendUint64([]byte{'i'}, id.Hi)
	return binary.BigEndian.AppendUint64(key, id.Lo)
}

func recordKey(ref uint32) []byte { return binary.BigEndian.AppendUint32([]byte{'s'}, ref) }

// Write emits one complete, range-readable index without taking ownership of dst.
func (b *Builder) Write(dst io.Writer) error {
	return b.write(dst, false)
}

// WriteObject publishes an immutable index object; its enclosing part still needs catalog publication.
func (b *Builder) WriteObject(ctx context.Context, dst backend.Backend, key string) error {
	w, err := backend.CreateObjectDeferred(ctx, dst, key)
	if err != nil {
		return err
	}
	defer w.Abort()
	if err := b.Write(w); err != nil {
		return err
	}
	return w.Commit(ctx)
}

func (b *Builder) write(dst io.Writer, spill bool) error {
	if err := b.prepareMergedPostings(); err != nil {
		return err
	}
	// The table writer requires ascending keys across all sections.
	// Separate key prefixes let readers seek to one section independently.
	w := NewTableWriter(dst)
	w.seriesCount = uint32(len(b.records))
	w.parentDigest = b.parentDigest
	if spill {
		w.parentDigest = postingsSpillDigest
	}
	postings := postingsWriter{table: w}
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(len(b.records)))
	if err := w.Append([]byte{'c'}, count[:]); err != nil {
		return err
	}
	names := b.postingNames()
	if b.mergedPostings != nil {
		if err := b.writeMergedPostings(w, 'h'); err != nil {
			return err
		}
	}
	var labelKey [128]byte
	keyScratch := labelKey[:0]
	if err := b.writePresencePostings(&postings, names, keyScratch); err != nil {
		return err
	}
	if !spill {
		if err := b.writeIDs(w); err != nil {
			return err
		}
	}
	if b.mergedPostings != nil {
		if err := b.writeMergedPostings(w, 'n'); err != nil {
			return err
		}
	}
	if err := b.writeNameFlags(w, names, keyScratch); err != nil {
		return err
	}
	if b.mergedPostings != nil {
		if err := b.writeMergedPostings(w, 'p'); err != nil {
			return err
		}
	}
	if err := b.writeValuePostings(&postings, names, keyScratch); err != nil {
		return err
	}
	if !spill {
		if err := b.writeDescriptors(w); err != nil {
			return err
		}
	}
	return w.Finish()
}

func (b *Builder) postingNames() []string {
	names := make([]string, 0, len(b.names))
	for name := range b.names {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (b *Builder) writePresencePostings(w *postingsWriter, names []string, key []byte) error {
	for _, name := range names {
		key = appendLabelKey(key[:0], 'h', []byte(name))
		if err := w.write(key, b.names[name].refs); err != nil {
			return err
		}
	}
	return nil
}

func (b *Builder) writeNameFlags(w *TableWriter, names []string, key []byte) error {
	for _, name := range names {
		value := byte(0)
		if b.names[name].nonString {
			value = 1
		}
		key = appendLabelKey(key[:0], 'n', []byte(name))
		if err := w.Append(key, []byte{value}); err != nil {
			return err
		}
	}
	return nil
}

func (b *Builder) writeIDs(w *TableWriter) error {
	// ID lookups use inline metadata and the ordinal shared by postings and descriptors.
	var idKeyBuffer [17]byte
	idKeyBuffer[0] = 'i'
	var idValueBuffer [45]byte
	idValue := idValueBuffer[:0]
	for i, r := range b.records {
		idValue = binary.BigEndian.AppendUint32(idValue[:0], uint32(i))
		idValue = appendMetadata(idValue, r.meta)
		binary.BigEndian.PutUint64(idKeyBuffer[1:9], r.id.Hi)
		binary.BigEndian.PutUint64(idKeyBuffer[9:], r.id.Lo)
		if err := w.Append(idKeyBuffer[:], idValue); err != nil {
			return err
		}
	}
	return nil
}

func (b *Builder) writeDescriptors(w *TableWriter) error {
	// Descriptor records store the canonical bytes under the local ordinal.
	// Borrowed builders translate that ordinal back to a row in the source view.
	var value []byte
	view := b.View()
	var recordKeyBuffer [5]byte
	recordKeyBuffer[0] = 's'
	for i, r := range b.records {
		value = binary.BigEndian.AppendUint64(value[:0], r.id.Hi)
		value = binary.BigEndian.AppendUint64(value, r.id.Lo)
		value = appendMetadata(value, r.meta)
		start := len(value)
		if b.borrowed != nil {
			value = b.borrowed.AppendCanonical(value, int(b.borrowedRefs[i]))
		} else {
			value = view.AppendCanonical(value, i)
		}
		b.maxCanonicalBytes = max(b.maxCanonicalBytes, len(value)-start)
		binary.BigEndian.PutUint32(recordKeyBuffer[1:], uint32(i))
		if err := w.Append(recordKeyBuffer[:], value); err != nil {
			return err
		}
	}
	return nil
}

func (b *Builder) writeValuePostings(w *postingsWriter, names []string, key []byte) error {
	var values []string
	for _, name := range names {
		n := b.names[name]
		values = slices.Grow(values[:0], len(n.values))
		for value := range n.values {
			values = append(values, value)
		}
		// Escaping preserves byte order, including a prefix sorting before its extensions.
		slices.Sort(values)
		key = appendLabelKey(key[:0], 'p', []byte(name))
		nameBytes := len(key)
		for _, value := range values {
			key = appendEscaped(key[:nameBytes], []byte(value))
			if err := w.write(key, n.values[value].refs); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *Builder) addViewLabels(view series.View, i int, ref uint32) {
	resource, scope := view.Context(i)
	visitLabels(signal.Series{Resource: resource, Scope: scope}, func(name []byte, value signal.Value) {
		b.addLabel(ref, name, value)
	})
	view.EncodedAttributes(i, func(name, encoded []byte) { b.addEncodedLabel(ref, name, encoded) })
}

func (b *Builder) checkID(id signal.SeriesID) error {
	if uint64(len(b.records)) >= math.MaxUint32 {
		return errors.New("seriesindex: too many series")
	}
	if len(b.records) > 0 && b.records[len(b.records)-1].id.Compare(id) >= 0 {
		return errors.New("seriesindex: series are not ordered")
	}
	return nil
}

func (b *Builder) appendRecord(id signal.SeriesID, meta Metadata, canonicalBytes int) uint32 {
	b.encodedRaw = buildbudget.Add(b.encodedRaw, int64(canonicalBytes)+184)
	b.encodedRecords = buildbudget.Add(b.encodedRecords, 2)
	ref := uint32(len(b.records))
	prior := cap(b.records)
	b.records = append(b.records, record{id: id, meta: meta})
	b.bytes += int64(cap(b.records)-prior) * memsize.Of[record]()
	return ref
}

// Index opens identities by canonical ID and local reference, retaining no per-series map.
type Index struct {
	referencesMu      sync.Mutex
	referencesChecked atomic.Bool
	table             *Table
	count             uint32
}

// Open validates the index header using bounded ranged reads.
func Open(ctx context.Context, b backend.Backend, key string) (*Index, error) {
	t, err := OpenTable(ctx, b, key)
	if err != nil {
		return nil, err
	}
	count := t.seriesCount
	if t.parentDigest == postingsSpillDigest || uint64(count)*2+1 > uint64(t.count) {
		return nil, errors.Wrap(ErrCorrupt, "series count bounds")
	}
	return &Index{table: t, count: count}, nil
}

// ParentDigest returns the parent manifest digest carried by the index.
func (r *Index) ParentDigest() [32]byte { return r.table.parentDigest }

// Count returns the number of distinct identities in this part.
func (r *Index) Count() uint32 { return r.count }

// MaxPageBytes bounds one cursor's encoded/decoded workspace.
func (r *Index) MaxPageBytes() int64 { return r.table.MaxPageBytes() }

// Lookup retrieves an owned identity and metadata by canonical ID.
func (r *Index) Lookup(ctx context.Context, id signal.SeriesID) (signal.Series, Metadata, bool, error) {
	c := r.table.Cursor(ctx)
	key := idKey(id)
	if !c.Seek(key) {
		return signal.Series{}, Metadata{}, false, c.Err()
	}
	if !bytes.Equal(c.Key(), key) {
		return signal.Series{}, Metadata{}, false, nil
	}
	ref, inlineMeta, inline, err := decodeIDValue(c.Value())
	if err != nil {
		return signal.Series{}, Metadata{}, false, err
	}
	got, s, meta, err := r.Series(ctx, ref)
	if err != nil {
		return signal.Series{}, Metadata{}, false, err
	}
	if got != id {
		return signal.Series{}, Metadata{}, false, errors.Wrap(ErrCorrupt, "reference identity mismatch")
	}
	if inline && !equalMetadata(inlineMeta, meta) {
		return signal.Series{}, Metadata{}, false, errors.Wrap(ErrCorrupt, "ID metadata mismatch")
	}
	return s, meta, true, nil
}

// Series returns an owned identity at a part-local reference.
func (r *Index) Series(ctx context.Context, ref uint32) (signal.SeriesID, signal.Series, Metadata, error) {
	if ref >= r.count {
		return signal.SeriesID{}, signal.Series{}, Metadata{}, errors.Wrap(ErrCorrupt, "reference bounds")
	}
	c := r.table.Cursor(ctx)
	key := recordKey(ref)
	if !c.Seek(key) {
		if c.Err() != nil {
			return signal.SeriesID{}, signal.Series{}, Metadata{}, c.Err()
		}
		return signal.SeriesID{}, signal.Series{}, Metadata{}, errors.Wrap(ErrCorrupt, "missing identity")
	}
	if !bytes.Equal(c.Key(), key) {
		return signal.SeriesID{}, signal.Series{}, Metadata{}, errors.Wrap(ErrCorrupt, "missing identity")
	}
	id, data, meta, err := decodeRecord(c.Value())
	if err != nil {
		return signal.SeriesID{}, signal.Series{}, Metadata{}, err
	}
	owned := bytes.Clone(data)
	s, n, err := signal.DecodeSeries(owned)
	if err != nil {
		return signal.SeriesID{}, signal.Series{}, Metadata{}, errors.Wrap(ErrCorrupt, "identity payload")
	}
	if n != len(owned) || signal.HashBytes(owned) != id {
		return signal.SeriesID{}, signal.Series{}, Metadata{}, errors.Wrap(ErrCorrupt, "identity hash")
	}
	return id, s, meta, nil
}

func decodeRecord(data []byte) (signal.SeriesID, []byte, Metadata, error) {
	if len(data) < 25 {
		return signal.SeriesID{}, nil, Metadata{}, errors.Wrap(ErrCorrupt, "short identity")
	}
	id := signal.SeriesID{Hi: binary.BigEndian.Uint64(data), Lo: binary.BigEndian.Uint64(data[8:])}
	meta, raw, err := decodeMetadata(data[16:])
	if err != nil {
		return signal.SeriesID{}, nil, Metadata{}, err
	}
	return id, raw, meta, nil
}

func (b *Builder) initPostings() {
	if b.names == nil {
		b.names = make(map[string]*namePosting)
		b.bytes += memsize.MapBase
	}
}

func (b *Builder) addLabel(ref uint32, name []byte, value signal.Value) {
	b.valueScratch = signal.AppendValue(b.valueScratch[:0], value)
	b.addEncodedLabel(ref, name, b.valueScratch)
}

func (b *Builder) addEncodedLabel(ref uint32, name, encoded []byte) {
	b.initPostings()
	n := b.names[string(name)]
	if n == nil {
		n = &namePosting{values: make(map[string]*valuePosting), keyBytes: 3 + len(name) + bytes.Count(name, []byte{0})}
		b.names[string(name)] = n
		b.bytes += int64(len(name)) + memsize.MapEntry[string, *namePosting]() + memsize.Of[namePosting]() + memsize.MapBase
	}
	n.nonString = n.nonString || signal.ValueKind(encoded[0]) != signal.KindStr
	if len(n.refs) == 0 || n.refs[len(n.refs)-1] != ref {
		prior := cap(n.refs)
		n.refs = append(n.refs, ref)
		b.bytes += int64(cap(n.refs)-prior) * 4
	}
	// Only a new key takes ownership of encoded bytes.
	p := n.values[string(encoded)]
	if p == nil {
		p = &valuePosting{keyBytes: n.keyBytes + 2 + len(encoded) + bytes.Count(encoded, []byte{0})}
		n.values[string(encoded)] = p
		b.maxKeyBytes = max(b.maxKeyBytes, p.keyBytes+4)
		b.bytes += int64(len(encoded)) + memsize.MapEntry[string, *valuePosting]() + memsize.Of[valuePosting]()
	}
	b.encodedRaw = buildbudget.Add(b.encodedRaw, 2*int64(n.keyBytes)+int64(p.keyBytes)+129)
	b.encodedRecords = buildbudget.Add(b.encodedRecords, 3)
	if len(p.refs) > 0 && p.refs[len(p.refs)-1] == ref {
		return
	}
	prior := cap(p.refs)
	p.refs = append(p.refs, ref)
	b.bytes += int64(cap(p.refs)-prior) * 4
}

type postingsWriter struct {
	table      *TableWriter
	key, value []byte
}

func (w *postingsWriter) write(prefix []byte, refs []uint32) error {
	for len(refs) > 0 {
		n := min(postingChunk, len(refs))
		w.key = append(w.key[:0], prefix...)
		w.key = binary.BigEndian.AppendUint32(w.key, refs[n-1])
		w.value = binary.AppendUvarint(w.value[:0], uint64(n))
		prior := uint32(0)
		for _, ref := range refs[:n] {
			w.value = binary.AppendUvarint(w.value, uint64(ref-prior))
			prior = ref
		}
		if err := w.table.Append(w.key, w.value); err != nil {
			return err
		}
		refs = refs[n:]
	}
	return nil
}

func (b *Builder) prepareMergedPostings() error {
	if b.mergedPostings != nil {
		for _, source := range b.mergedPostings.sources {
			for _, pair := range source.pairs {
				if pair.output >= uint32(len(b.records)) {
					return errors.New("seriesindex: output reference bounds")
				}
			}
		}
	}
	if b.mergedPostings != nil {
		b.mergedPostings.selectCovering(b.Count())
	}
	if b.mergedPostings != nil && !b.mergedPostings.dense() {
		view := b.View()
		for i := range b.Count() {
			resource, scope := view.Context(i)
			visitLabels(signal.Series{Resource: resource, Scope: scope}, func(name []byte, value signal.Value) {
				b.addLabel(uint32(i), name, value)
			})
			view.EncodedAttributes(i, func(name, encoded []byte) { b.addEncodedLabel(uint32(i), name, encoded) })
		}
		b.mergedPostings = nil
		b.fallbackBytes = 0
	}
	return nil
}
