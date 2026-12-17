package engine

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/signal"
)

type compactSidxPlan struct {
	bindings []compactSidxBinding
	refs     []bucketindex.MetricSeriesRef
	handles  []*seriesRootHandle
}

type compactSidxCandidate struct {
	binding compactSidxBinding
	root    *seriesRootHandle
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
	var candidates []compactSidxCandidate
	for _, root := range snapshot.roots {
		i, found := slices.BinarySearchFunc(ranges, root.binding.Prefix, compareMetricSeriesRange)
		if !found {
			continue
		}
		rng := ranges[i]
		binding := compactSidxBinding{root: rng.Root, ReferenceRange: seriestable.ReferenceRange{
			Digest: root.binding.ManifestDigest, First: rng.First, Count: rng.Count,
		}}
		candidates = append(candidates, compactSidxCandidate{binding: binding, root: root})
		if uint64(rng.Count) < uint64(len(p.runs)) {
			continue
		}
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
			p.referencePlan = compactSidxPlan{bindings: []compactSidxBinding{binding}, refs: refs, handles: []*seriesRootHandle{root}}
			return nil
		}
	}
	if len(candidates) != len(snapshot.roots) {
		return nil
	}
	return p.planCompactSidxMulti(ctx, candidates)
}

func (p *partStreamWriter) planCompactSidxMulti(ctx context.Context, candidates []compactSidxCandidate) error {
	if len(candidates) < 2 {
		return nil
	}
	slices.SortFunc(candidates, func(a, b compactSidxCandidate) int { return cmp.Compare(a.binding.First, b.binding.First) })
	plan := compactSidxPlan{refs: make([]bucketindex.MetricSeriesRef, len(p.runs))}
	unresolved := len(p.runs)
	for _, candidate := range candidates {
		binding := candidate.binding
		if n := len(plan.bindings); n > 0 {
			previous := plan.bindings[n-1]
			if binding.First-previous.First < bucketindex.MetricSeriesRef(previous.Count) {
				continue
			}
		}
		resolved, err := p.fillCompactSidxRefs(ctx, candidate, plan.refs)
		if err != nil {
			return err
		}
		if resolved > 0 {
			plan.bindings = append(plan.bindings, binding)
			plan.handles = append(plan.handles, candidate.root)
			unresolved -= resolved
		}
		if unresolved == 0 {
			break
		}
	}
	if unresolved != 0 {
		return nil
	}
	header := appendCompactSidxHeader(nil, len(plan.refs), p.rows, plan.bindings)
	width := compactSidxWidth(len(p.runs) == p.rows)
	if len(header) > sidecar.ScratchBytes-4 || len(header) >= len(p.runs)*(sidxIDBytes-width) {
		return nil
	}
	for _, root := range plan.handles {
		root.acquire()
	}
	p.referencePlan = plan
	return nil
}

//nolint:contextcheck // The sequential dictionary scan uses the reader's build context.
func (p *partStreamWriter) fillCompactSidxRefs(
	ctx context.Context, candidate compactSidxCandidate, refs []bucketindex.MetricSeriesRef,
) (_ int, err error) {
	cached, resolved := false, 0
	_ = candidate.root.run.WithCachedIDs(func(ids []signal.SeriesID) error {
		if len(ids) == 0 {
			return nil
		}
		cached = true
		at := 0
		for i, ref := range refs {
			if ref != 0 {
				continue
			}
			id := u128ToID(p.runs[i].Value)
			for at < len(ids) && ids[at].Compare(id) < 0 {
				at++
			}
			if at == len(ids) {
				break
			}
			if ids[at] == id {
				refs[i] = candidate.binding.First + bucketindex.MetricSeriesRef(at)
				resolved++
			}
		}
		return nil
	})
	if cached {
		return resolved, ctx.Err()
	}
	reader, err := candidate.root.run.OpenReferences(ctx, candidate.binding.ReferenceRange)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	if uint64(candidate.binding.Count) <= 8*uint64(len(p.runs)) {
		return p.scanCompactSidxRefs(reader, refs)
	}
	for i, ref := range refs {
		if ref != 0 {
			continue
		}
		value, found, err := reader.ReferenceOf(u128ToID(p.runs[i].Value))
		if err != nil {
			return 0, err
		}
		if found {
			refs[i] = value
			resolved++
		}
	}
	return resolved, nil
}

func (p *partStreamWriter) scanCompactSidxRefs(
	reader *seriestable.ReferenceReader, refs []bucketindex.MetricSeriesRef,
) (int, error) {
	at, resolved := 0, 0
	err := reader.ScanIDs(func(ref bucketindex.MetricSeriesRef, id signal.SeriesID) bool {
		for at < len(refs) {
			if refs[at] != 0 {
				at++
				continue
			}
			order := u128ToID(p.runs[at].Value).Compare(id)
			if order > 0 {
				break
			}
			if order == 0 {
				refs[at] = ref
				resolved++
			}
			at++
		}
		return at < len(refs)
	})
	return resolved, err
}

func (p compactSidxPlan) release() {
	for _, root := range p.handles {
		root.release()
	}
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

func (p *partStreamWriter) writeCompactSidx(ctx context.Context) ([4]byte, error) {
	var scratch [256]byte
	refs := p.referencePlan.refs
	header := appendCompactSidxHeader(scratch[:0], len(refs), p.rows, p.referencePlan.bindings)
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
