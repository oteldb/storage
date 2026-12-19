package seriesindex

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func buildMetricPostings(b *Builder, entries []MetricIdentity) error {
	var s signal.Series
	var canonical []byte
	for i, entry := range entries {
		n, err := signal.DecodeSeriesInto(&s, entry.Descriptor)
		if err != nil || n != len(entry.Descriptor) {
			return errors.New("seriesindex: invalid metric descriptor")
		}
		canonical = s.AppendHashInput(canonical[:0])
		if !bytes.Equal(entry.Descriptor, canonical) {
			return errors.New("seriesindex: noncanonical metric descriptor")
		}
		visitLabels(s, func(name []byte, value signal.Value) { b.addLabel(uint32(i), name, value) })
	}
	return nil
}

func writeMetricPresence(w *TableWriter, b *Builder, names []string) error {
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], w.seriesCount)
	if err := w.Append([]byte{'c'}, count[:]); err != nil {
		return err
	}
	var key [128]byte
	return b.writePresencePostings(&postingsWriter{table: w}, names, key[:0])
}

func writeMetricLabels(w *TableWriter, b *Builder, names []string, entries []MetricIdentity) error {
	var labelKey [128]byte
	if err := b.writeNameFlags(w, names, labelKey[:0]); err != nil {
		return err
	}
	if err := b.writeValuePostings(&postingsWriter{table: w}, names, labelKey[:0]); err != nil {
		return err
	}
	var scratch [5]byte
	var value [8]byte
	for i, entry := range entries {
		key := appendMetricOrdinal(scratch[:0], uint32(i))
		binary.BigEndian.PutUint64(value[:], uint64(entry.ID))
		if err := w.Append(key, value[:]); err != nil {
			return err
		}
	}
	return nil
}

func appendMetricOrdinal(dst []byte, ref uint32) []byte {
	return binary.BigEndian.AppendUint32(append(dst, 'z'), ref)
}

// Resolve finds assigned identities matching typed label predicates.
func (d *MetricDictionary) Resolve(ctx context.Context, matchers []fetch.Matcher) (*MetricMatches, error) {
	return d.ResolveWithOrdinals(ctx, matchers, nil)
}

// ResolveWithOrdinals borrows validated ID column values while the iterator is open.
func (d *MetricDictionary) ResolveWithOrdinals(
	ctx context.Context,
	matchers []fetch.Matcher,
	ids []signal.MetricSeriesID,
) (*MetricMatches, error) {
	if d.table.flags&metricPostingsFlag == 0 {
		return nil, errors.Wrap(ErrUnsupportedVersion, "metric dictionary has no label postings")
	}
	n := int64(max(len(matchers), 1))
	words := (int64(d.table.seriesCount) + 63) / 64
	reserved := buildbudget.Add(buildbudget.Mul(n+4, d.MaxPageBytes()), buildbudget.Mul(n, 8*words))
	budget := readbudget.From(ctx)
	if err := budget.Reserve(reserved); err != nil {
		return nil, err
	}
	index := Index{table: d.table, count: d.table.seriesCount}
	refs, err := index.Resolve(ctx, matchers)
	if err != nil {
		budget.Release(reserved)
		return nil, err
	}
	reader := d.Reader(ctx)
	reader.UseOrdinals(ids)
	return &MetricMatches{
		refs: refs, reader: reader,
		budget: budget, bytes: reserved, count: index.count,
	}, nil
}

// MetricMatches iterates matched descriptors in assigned-ID order.
type MetricMatches struct {
	refs   postings.Postings
	reader *MetricDictionaryReader
	budget *readbudget.Budget
	bytes  int64
	count  uint32
	entry  MetricIdentity
	err    error
}

// Next advances to the next matched identity.
func (m *MetricMatches) Next() bool {
	m.entry = MetricIdentity{}
	if m.refs == nil || m.err != nil {
		return false
	}
	if !m.refs.Next() {
		m.err = m.refs.Err()
		return false
	}
	ref := m.refs.At()
	if ref.Hi != 0 || ref.Lo >= uint64(m.count) {
		m.err = errors.Wrap(ErrCorrupt, "metric postings ordinal")
		return false
	}
	m.entry, m.err = m.reader.IdentityAt(uint32(ref.Lo))
	return m.err == nil
}

// At borrows the current identity until Next or Close.
func (m *MetricMatches) At() MetricIdentity { return m.entry }

// Err returns the iteration error.
func (m *MetricMatches) Err() error { return m.err }

// Close releases the cursor scratch reservation.
func (m *MetricMatches) Close() error {
	if m.refs != nil {
		m.budget.Release(m.bytes)
		m.refs, m.reader = nil, nil
		m.entry = MetricIdentity{}
	}
	return nil
}

// Ordinal returns the current descriptor position in this dictionary.
func (m *MetricMatches) Ordinal() uint32 { return uint32(m.refs.At().Lo) }

// IdentityAt returns a borrowed descriptor by its checked dictionary ordinal.
func (r *MetricDictionaryReader) IdentityAt(ref uint32) (MetricIdentity, error) {
	var id signal.MetricSeriesID
	if r.ordinals != nil {
		if uint64(ref) >= uint64(len(r.ordinals)) {
			return MetricIdentity{}, errors.Wrap(ErrCorrupt, "missing metric ordinal")
		}
		id = r.ordinals[ref]
	} else {
		var scratch [5]byte
		key := appendMetricOrdinal(scratch[:0], ref)
		ordinal := r.aliases
		if !ordinal.Seek(key) || !bytes.Equal(ordinal.Key(), key) || len(ordinal.Value()) != 8 {
			return MetricIdentity{}, errors.Join(ordinal.Err(), errors.Wrap(ErrCorrupt, "missing metric ordinal"))
		}
		id = signal.MetricSeriesID(binary.BigEndian.Uint64(ordinal.Value()))
	}
	raw, found, err := r.Descriptor(id)
	if err != nil {
		return MetricIdentity{}, err
	}
	if !found {
		return MetricIdentity{}, errors.Wrap(ErrCorrupt, "metric ordinal without descriptor")
	}
	return MetricIdentity{ID: id, Descriptor: raw}, nil
}
