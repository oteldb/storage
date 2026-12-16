package engine

import (
	"bytes"
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/partid"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
)

type descriptorOrdinal struct {
	id     signal.SeriesID
	ref    uint32
	source uint8
}

type rawDescriptorMerge struct {
	e        *Engine
	readers  []*seriestable.Reader
	indexes  []*seriesindex.Index
	postings *seriesindex.PostingMerge
	winners  []descriptorOrdinal
	budget   descriptorOutputBudget
	roots    []*seriesRootHandle
}

func (e *Engine) buildRawSeriesMerge(ctx context.Context, sources []*seriesRootHandle, allowance int64) (_ []*seriesRootHandle, err error) {
	m := rawDescriptorMerge{
		e: e, readers: make([]*seriestable.Reader, len(sources)),
		indexes: make([]*seriesindex.Index, len(sources)),
		budget:  descriptorOutputBudget{allowance: allowance, maxOutputs: len(sources) - 1},
	}
	defer func() {
		for _, r := range m.readers {
			_ = r.Close()
		}
		if err != nil {
			e.discardSeriesOutputs(ctx, m.roots)
		}
	}()
	for i, source := range sources {
		m.indexes[i] = source.run.PostingIndex()
		m.readers[i], err = source.run.NewReader(ctx)
		if err != nil {
			return nil, err
		}
		m.readers[i].StreamPages()
	}
	if descriptorOutputUpperBound(sources, allowance) >= len(sources) {
		if err := preflightRawSeriesMerge(ctx, sources, m.readers, m.budget); err != nil {
			return nil, err
		}
	}
	m.reset(ctx)
	if err := walkDescriptorIDs(ctx, m.readers, func(id signal.SeriesID, source int, ref uint32) error {
		return m.append(ctx, id, source, ref, sources[source].run.MaxCanonicalBytes())
	}); err != nil {
		return nil, err
	}

	if err := m.flush(ctx); err != nil {
		return nil, err
	}
	return m.roots, nil
}

func (m *rawDescriptorMerge) reset(ctx context.Context) {
	m.winners = m.winners[:0]
	if !m.e.cfg.AssignedMetricIDs {
		m.postings = seriesindex.NewPostingMerge(ctx, m.indexes)
	}
}

func (m *rawDescriptorMerge) append(ctx context.Context, id signal.SeriesID, source int, ref uint32, maxCanonical int64) error {
	n := len(m.winners)
	if n != 0 && m.winners[n-1].id == id {
		entry := m.winners[n-1]
		winner, err := m.readers[entry.source].LookupOrdinal(id, entry.ref)
		if err != nil {
			return err
		}
		candidate, err := m.readers[source].LookupOrdinal(id, ref)
		if err != nil {
			return err
		}
		if !bytes.Equal(winner, candidate) {
			return errors.New("engine: conflicting compacted series identity")
		}
		// Equal descriptors have identical label membership. The winner's mapping suffices.
		return nil
	}

	split, err := m.budget.append(maxCanonical)
	if err != nil {
		return err
	}
	if split {
		if err := m.flush(ctx); err != nil {
			return err
		}
	}
	if m.postings != nil {
		if err := m.postings.Append(source, ref, uint32(len(m.winners))); err != nil {
			return err
		}
	}
	m.winners = append(m.winners, descriptorOrdinal{id: id, ref: ref, source: uint8(source)})
	return nil
}

func (m *rawDescriptorMerge) flush(ctx context.Context) error {
	if len(m.winners) == 0 {
		return nil
	}
	prefix := m.e.cfg.Prefix + "/s-" + partid.New().String()
	run, err := m.writeRun(ctx, prefix)
	if err != nil {
		m.e.deletePrivateSeriesRun(ctx, prefix)
		return err
	}
	h := &seriesRootHandle{binding: bucketindex.SeriesRoot{Prefix: prefix, ManifestDigest: run.Digest()}, run: run}
	h.acquire()
	m.roots = append(m.roots, h)
	m.reset(ctx)
	return nil
}

func (m *rawDescriptorMerge) writeRun(ctx context.Context, prefix string) (*seriestable.Run, error) {
	rawAt := func(i int) ([]byte, error) {
		entry := m.winners[i]
		return m.readers[entry.source].LookupOrdinal(entry.id, entry.ref)
	}
	if m.e.cfg.AssignedMetricIDs {
		identities := make([]seriesindex.MetricIdentity, 0, len(m.winners))
		for i, entry := range m.winners {
			raw, err := rawAt(i)
			if err != nil {
				return nil, err
			}
			identities = append(identities, seriesindex.MetricIdentity{
				ID: signal.MetricSeriesID(entry.id.Lo), Descriptor: bytes.Clone(raw),
			})
		}
		return seriestable.WriteAssigned(ctx, m.e.cfg.Backend, prefix, identities, m.e.seriesIDs)
	}
	return seriestable.WriteOrdinalMerge(ctx, m.e.cfg.Backend, prefix, len(m.winners), m.postings,
		func(i int) signal.SeriesID { return m.winners[i].id }, rawAt, m.e.seriesIDs)
}

// descriptorOutputBudget is shared by the ID-only preflight and the writer so a
// rejected merge never starts writing postings or output roots.
type descriptorOutputBudget struct {
	allowance, used, largest int64
	maxOutputs, splits       int
}

func descriptorRowCost(maxCanonical int64) int64 {
	return buildbudget.Add(512, buildbudget.Mul(maxCanonical, 4))
}

func descriptorOutputScratch(maxCanonical int64) int64 {
	return buildbudget.Mul(max(64<<10, maxCanonical), 32)
}

func (b *descriptorOutputBudget) append(maxCanonical int64) (bool, error) {
	cost := descriptorRowCost(maxCanonical)
	largest := max(b.largest, maxCanonical)
	need := buildbudget.Add(buildbudget.Add(b.used, cost), descriptorOutputScratch(largest))
	if need <= b.allowance {
		b.used = buildbudget.Add(b.used, cost)
		b.largest = largest
		return false, nil
	}
	if buildbudget.Add(cost, descriptorOutputScratch(maxCanonical)) > b.allowance {
		return false, errors.New("engine: series identity exceeds merge allowance")
	}
	if b.splits+1 >= b.maxOutputs {
		return false, errDescriptorNoGain
	}
	b.splits++
	b.used, b.largest = cost, maxCanonical
	return true, nil
}

func descriptorOutputUpperBound(sources []*seriesRootHandle, allowance int64) int {
	var rows, largest int64
	for _, source := range sources {
		rows += int64(source.run.Count())
		largest = max(largest, source.run.MaxCanonicalBytes())
	}
	capacity := (allowance - descriptorOutputScratch(largest)) / descriptorRowCost(largest)
	if capacity <= 0 || rows == 0 {
		return len(sources)
	}
	return int(min(int64(len(sources)), 1+(rows-1)/capacity))
}

func preflightRawSeriesMerge(
	ctx context.Context, sources []*seriesRootHandle, readers []*seriestable.Reader, budget descriptorOutputBudget,
) error {
	var previous signal.SeriesID
	first := true
	return walkDescriptorIDs(ctx, readers, func(id signal.SeriesID, source int, _ uint32) error {
		if !first && id == previous {
			return nil
		}
		first, previous = false, id
		_, err := budget.append(sources[source].run.MaxCanonicalBytes())
		return err
	})
}

func walkDescriptorIDs(ctx context.Context, readers []*seriestable.Reader, visit func(signal.SeriesID, int, uint32) error) error {
	var ids [maxDescriptorMergeInputs]postings.Postings
	var positions [maxDescriptorMergeInputs]uint32
	var live [maxDescriptorMergeInputs]bool
	for i, r := range readers {
		ids[i] = r.IDs(ctx)
		live[i] = ids[i].Next()
	}
	for {
		selected := -1
		for i := range readers {
			if live[i] && (selected < 0 || ids[i].At().Compare(ids[selected].At()) < 0) {
				selected = i
			}
		}
		if selected < 0 {
			break
		}
		if err := visit(ids[selected].At(), selected, positions[selected]); err != nil {
			return err
		}
		positions[selected]++
		live[selected] = ids[selected].Next()
	}
	for _, cursor := range ids[:len(readers)] {
		if err := cursor.Err(); err != nil {
			return err
		}
	}
	return nil
}
