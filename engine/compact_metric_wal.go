package engine

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

type compactWALDictionary struct {
	root  *seriesRootHandle
	first uint64
}

func (e *Engine) compactWALDictionaryLocked(everySeries bool) compactWALDictionary {
	if everySeries || !e.cfg.MetricSeriesReferences || !e.packedWALEnabled() ||
		e.metricFeatures&bucketindex.MetricFeatureCompactReferenceWAL == 0 || e.seriesTable == nil {
		return compactWALDictionary{}
	}
	for _, root := range slices.Backward(e.seriesTable.roots) {
		i, found := slices.BinarySearchFunc(e.metricSeriesRanges, root.binding.Prefix, compareMetricSeriesRange)
		if found {
			root.acquire()
			return compactWALDictionary{root: root, first: uint64(e.metricSeriesRanges[i].First)}
		}
	}
	return compactWALDictionary{}
}

func (d compactWALDictionary) release() {
	if d.root != nil {
		d.root.release()
	}
}

func (b *walBatch) writeCompactWALReferences(
	start, end int, ids []signal.SeriesID, first uint64, sample func(int) (int64, float64),
) (bool, error) {
	if len(ids) == 0 || end-start < 2 {
		return false, nil
	}
	var refs [wal.MaxPackedReferences]uint64
	for i, id := range b.order[start:end] {
		ref, found := slices.BinarySearchFunc(ids, id, signal.SeriesID.Compare)
		if !found {
			return false, nil
		}
		refs[i] = first + uint64(ref)
	}
	return b.fw.WriteCompactReferences(refs[:end-start], sample)
}

func (e *Engine) replayMetricWAL(ctx context.Context, dir string, replay func(wal.Handlers) error) error {
	handlers := e.salvageHandlers(ctx, dir)
	if e.cfg.AssignedMetricIDs {
		if !e.assignedReady.Load() {
			return errors.New("engine: load assigned metric catalog before replay")
		}
		return replay(e.assignedReplayHandlers(ctx, handlers))
	}
	if e.metricFeatures&bucketindex.MetricFeatureCompactReferenceWAL == 0 {
		return replay(handlers)
	}
	r := compactWALReplay{engine: e}
	defer r.close()
	handlers.OnCompactReferences = func(refs []uint64, timestamps []int64, values []float64) error {
		return r.apply(ctx, refs, timestamps, values)
	}
	return replay(handlers)
}

type compactWALReplay struct {
	engine *Engine
	run    *compactSidxReader
	reader *seriestable.ReferenceReader
}

func (r *compactWALReplay) close() {
	if r.reader != nil {
		_ = r.reader.Close()
		r.run.release()
		r.run, r.reader = nil, nil
	}
}

//nolint:contextcheck // The dictionary reader retains the replay context until its lease is closed.
func (r *compactWALReplay) apply(ctx context.Context, refs []uint64, timestamps []int64, values []float64) error {
	if r.run == nil || !includesWALRef(r.run.binding.ReferenceRange, refs[0]) {
		if err := r.open(ctx, refs[0]); err != nil {
			return err
		}
	}
	var ids [wal.MaxPackedReferences]signal.SeriesID
	for i, ref := range refs {
		id, err := r.reader.ID(bucketindex.MetricSeriesRef(ref))
		if err != nil {
			return err
		}
		ids[i] = id
	}
	for i, id := range ids[:len(refs)] {
		if err := r.engine.replayDescriptorReference(ctx, id); err != nil {
			return err
		}
		if err := r.engine.replayResidentGuard(1); err != nil {
			return err
		}
		r.engine.head.replaySamples(id, timestamps[i:i+1], values[i:i+1])
	}
	return nil
}

func (r *compactWALReplay) open(ctx context.Context, ref uint64) error {
	r.close()
	e := r.engine
	for _, rng := range e.metricSeriesRanges {
		binding := compactSidxBinding{root: rng.Root, ReferenceRange: seriestable.ReferenceRange{
			First: rng.First, Count: rng.Count,
		}}
		if !includesWALRef(binding.ReferenceRange, ref) {
			continue
		}
		digest, ok := e.walReferenceRoot(rng.Root)
		if !ok {
			break
		}
		binding.Digest = digest
		run, err := openCompactSidxRun(withCompactSidxRoots(ctx, e.seriesTable), e.cfg.Backend, binding)
		if err != nil {
			return err
		}
		reader, err := run.run.OpenReferences(ctx, binding.ReferenceRange)
		if err != nil {
			run.release()
			return err
		}
		r.run, r.reader = run, reader
		return nil
	}
	return errors.Wrap(wal.ErrCorrupt, "metric reference dictionary is unavailable")
}

func includesWALRef(rng seriestable.ReferenceRange, ref uint64) bool {
	first := uint64(rng.First)
	return ref >= first && ref-first < uint64(rng.Count)
}

func (e *Engine) walReferenceRoot(prefix string) ([32]byte, bool) {
	if e.seriesTable != nil {
		for _, root := range e.seriesTable.roots {
			if root.binding.Prefix == prefix {
				return root.binding.ManifestDigest, true
			}
		}
	}
	for _, root := range e.seriesRetired {
		if root.Prefix == prefix {
			return root.ManifestDigest, true
		}
	}
	return [32]byte{}, false
}
