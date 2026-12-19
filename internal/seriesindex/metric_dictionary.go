package seriesindex

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"io"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/signal"
)

const (
	metricDictionaryFlag = 1
	metricPostingsFlag   = 2
)

// MetricIdentity binds an assigned ID to its canonical descriptor.
type MetricIdentity struct {
	ID         signal.MetricSeriesID
	Descriptor []byte
}

// MetricDictionary is an immutable dictionary with 64-bit keys. The first candidate
// is derived from the descriptor. Only colliding identities need reverse entries.
type MetricDictionary struct {
	table *Table
	radix *metricRadixDirectory
}

// WriteMetricDictionary writes one run of identities in ascending assigned-ID order.
func WriteMetricDictionary(dst io.Writer, identities []MetricIdentity) error {
	return writeMetricDictionary(dst, identities, signal.MetricFingerprint)
}

// WriteIndexedMetricDictionary adds typed-label postings to an assigned-ID dictionary.
func WriteIndexedMetricDictionary(dst io.Writer, identities []MetricIdentity) error {
	return WriteMetricDictionaryBound(dst, identities, [32]byte{})
}

// WriteMetricDictionaryBound binds an indexed dictionary to its immutable manifest.
func WriteMetricDictionaryBound(dst io.Writer, identities []MetricIdentity, parent [32]byte) error {
	return writeBoundMetricRun(dst, identities, signal.MetricFingerprint, true, parent)
}

type metricAlias struct {
	fingerprint, id signal.MetricSeriesID
}

func writeMetricDictionary(dst io.Writer, identities []MetricIdentity, fingerprint func([]byte) signal.MetricSeriesID) error {
	return writeMetricRun(dst, identities, fingerprint, false)
}

func writeMetricRun(dst io.Writer, identities []MetricIdentity, fingerprint func([]byte) signal.MetricSeriesID, indexed bool) error {
	return writeBoundMetricRun(dst, identities, fingerprint, indexed, [32]byte{})
}

func writeBoundMetricRun(dst io.Writer, identities []MetricIdentity, fingerprint func([]byte) signal.MetricSeriesID,
	indexed bool, parent [32]byte,
) error {
	if uint64(len(identities)) > math.MaxUint32 {
		return errors.New("seriesindex: too many metric identities")
	}
	w := NewTableWriter(dst)
	w.flags = metricDictionaryFlag
	w.parentDigest = parent
	var aliases []metricAlias
	var last signal.MetricSeriesID
	for _, entry := range identities {
		if len(entry.Descriptor) == 0 || entry.ID <= last {
			return errors.New("seriesindex: metric dictionary requires nonempty descriptors and increasing IDs")
		}
		last = entry.ID
		if entry.ID >= signal.MetricCollisionBit {
			aliases = append(aliases, metricAlias{fingerprint(entry.Descriptor), entry.ID})
		} else if entry.ID != fingerprint(entry.Descriptor) {
			return errors.New("seriesindex: metric dictionary fingerprint mismatch")
		}
	}
	slices.SortStableFunc(aliases, func(a, b metricAlias) int { return cmp.Compare(a.fingerprint, b.fingerprint) })
	var key [17]byte
	for _, alias := range aliases {
		buf := appendMetricDictionaryKey(key[:0], 'a', alias.fingerprint)
		buf = binary.BigEndian.AppendUint64(buf, uint64(alias.id))
		if err := w.Append(buf, nil); err != nil {
			return err
		}
	}
	var b Builder
	var names []string
	if indexed {
		w.flags |= metricPostingsFlag
		w.seriesCount = uint32(len(identities))
		if err := buildMetricPostings(&b, identities); err != nil {
			return err
		}
		names = b.postingNames()
		if err := writeMetricPresence(w, &b, names); err != nil {
			return err
		}
	}
	for _, entry := range identities {
		if err := w.Append(appendMetricDictionaryKey(key[:0], 'i', entry.ID), entry.Descriptor); err != nil {
			return err
		}
	}
	if indexed {
		if err := writeMetricLabels(w, &b, names, identities); err != nil {
			return err
		}
	}
	return w.Finish()
}

// OpenMetricDictionary opens a run without retaining a per-series index in memory.
func OpenMetricDictionary(ctx context.Context, be backend.Backend, key string) (*MetricDictionary, error) {
	t, err := openTable(ctx, be, key, metricDictionaryFlag, metricDictionaryFlag|metricPostingsFlag)
	if err != nil {
		return nil, err
	}
	return &MetricDictionary{table: t}, nil
}

// PostingIndex exposes the label sections of an indexed dictionary.
func (d *MetricDictionary) PostingIndex() (*Index, error) {
	if d.table.flags&metricPostingsFlag == 0 {
		return nil, errors.Wrap(ErrUnsupportedVersion, "metric dictionary has no label postings")
	}
	return &Index{table: d.table, count: d.table.seriesCount}, nil
}

// MetricDictionaryReader borrows an immutable run with reusable lookup cursors.
type MetricDictionaryReader struct {
	ids, aliases *Cursor
	ordinals     []signal.MetricSeriesID
}

// Reader opens operation-local cursors. A reader must not be shared by goroutines.
func (d *MetricDictionary) Reader(ctx context.Context) *MetricDictionaryReader {
	ids := d.table.Cursor(ctx)
	ids.metricRadix = d.radix
	return &MetricDictionaryReader{ids: ids, aliases: d.table.Cursor(ctx)}
}

// UseOrdinals borrows validated ID column values in this run's ordinal order.
func (r *MetricDictionaryReader) UseOrdinals(ids []signal.MetricSeriesID) {
	r.ordinals = ids
}

// StreamPages uses writable page scratch for sequential reads.
func (r *MetricDictionaryReader) StreamPages() {
	r.ids.streaming, r.aliases.streaming = true, true
}

// MaxPageBytes bounds the scratch for one cursor over the dictionary.
func (d *MetricDictionary) MaxPageBytes() int64 { return d.table.MaxPageBytes() }

// Descriptor borrows the canonical descriptor until the reader's next lookup.
func (r *MetricDictionaryReader) Descriptor(id signal.MetricSeriesID) ([]byte, bool, error) {
	var scratch [9]byte
	key := appendMetricDictionaryKey(scratch[:0], 'i', id)
	if !r.ids.Seek(key) {
		return nil, false, r.ids.Err()
	}
	if !bytes.Equal(key, r.ids.Key()) {
		return nil, false, nil
	}
	raw := r.ids.Value()
	if id == 0 || len(raw) == 0 {
		return nil, false, errors.Wrap(ErrCorrupt, "metric descriptor")
	}
	return raw, true, nil
}

// Lookup resolves the exact canonical identity, including fingerprint collisions.
func (r *MetricDictionaryReader) Lookup(descriptor []byte) (signal.MetricSeriesID, bool, error) {
	id, _, err := r.lookup(signal.MetricFingerprint(descriptor), descriptor)
	return id, id != 0, err
}

// Visit borrows descriptors in ID order for the duration of visit.
func (r *MetricDictionaryReader) Visit(visit func(MetricIdentity) error) error {
	for ok := r.ids.Seek([]byte{'i'}); ok; ok = r.ids.Next() {
		key, descriptor := r.ids.Key(), r.ids.Value()
		if !bytes.HasPrefix(key, []byte{'i'}) {
			break
		}
		if len(key) != 9 || len(descriptor) == 0 {
			return errors.Wrap(ErrCorrupt, "metric dictionary entry")
		}
		id := signal.MetricSeriesID(binary.BigEndian.Uint64(key[1:]))
		if id == 0 {
			return errors.Wrap(ErrCorrupt, "zero metric ID")
		}
		if err := visit(MetricIdentity{ID: id, Descriptor: descriptor}); err != nil {
			return err
		}
	}
	return r.ids.Err()
}

// Probe resolves an exact descriptor and reports whether the fingerprint is occupied.
func (r *MetricDictionaryReader) Probe(fingerprint signal.MetricSeriesID, descriptor []byte) (signal.MetricSeriesID, bool, error) {
	return r.lookup(fingerprint, descriptor)
}

// lookup also reports whether the primary fingerprint is already owned.
func (r *MetricDictionaryReader) lookup(fingerprint signal.MetricSeriesID, descriptor []byte) (signal.MetricSeriesID, bool, error) {
	raw, occupied, err := r.Descriptor(fingerprint)
	if err != nil {
		return 0, false, err
	}
	if occupied && bytes.Equal(raw, descriptor) {
		return fingerprint, true, nil
	}
	var scratch [9]byte
	prefix := appendMetricDictionaryKey(scratch[:0], 'a', fingerprint)
	for ok := r.aliases.Seek(prefix); ok && bytes.HasPrefix(r.aliases.Key(), prefix); ok = r.aliases.Next() {
		occupied = true
		key := r.aliases.Key()
		if len(key) != 17 || len(r.aliases.Value()) != 0 {
			return 0, false, errors.Wrap(ErrCorrupt, "metric alias")
		}
		id := signal.MetricSeriesID(binary.BigEndian.Uint64(key[len(prefix):]))
		raw, found, err := r.Descriptor(id)
		if err != nil {
			return 0, false, err
		}
		if id < signal.MetricCollisionBit || !found {
			return 0, false, errors.Wrap(ErrCorrupt, "metric alias without a descriptor")
		}
		if bytes.Equal(raw, descriptor) {
			return id, occupied, nil
		}
	}
	return 0, occupied, r.aliases.Err()
}

func appendMetricDictionaryKey(dst []byte, section byte, id signal.MetricSeriesID) []byte {
	return binary.BigEndian.AppendUint64(append(dst, section), uint64(id))
}
