package engine

import (
	"cmp"
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/signal"
)

const (
	maxReplicaTrimSamples   = 64 << 10
	maxReplicaTrimWorkspace = 16 << 20
	maxReplicaTrimOrderIDs  = 1 << 20
)

type replicaSampleProof struct {
	timestamp       int64
	value, sf       uint64
	seen, ambiguous bool
}

// trimDiskReplicaLocked removes only unambiguous samples proved present in immutable parts.
// The caller owns catalog, writer and state. Proofs release writer and state ownership in batches.
func (e *Engine) trimDiskReplicaLocked(ctx context.Context) (rebuild bool, err error) {
	if e.hasDetachedSamples() || !e.diskSeriesCompleteLocked() {
		e.head.replicaTrim.clear()
		return false, nil
	}
	parts := e.readablePartsLocked()
	h := e.head
	if e.retireReplicaBatchSlabsLocked(ctx, parts) && h.bytes == 0 && !h.hasUnprovedEmptyIdentities() {
		return false, nil
	}
	h = e.head
	canStamp := e.canStampReplicaTrim(parts)
	if canStamp && h.replicaTrim.matches(e.indexVersion, e.generation.Term, parts) {
		if e.replicaIdentityCleanupDueLocked() {
			e.compactDiskHeadLocked()
		}
		return false, ctx.Err()
	}
	h.replicaTrim.clear()
	// The buffered minimum stays conservative after trimming. Keep the cleanup
	// path if the head also holds identities without sample buffers.
	if h.bufferedKnown && !h.hasUnprovedEmptyIdentities() {
		latest := minInt64
		for _, part := range parts {
			latest = max(latest, part.maxTime)
		}
		if h.bufferedMin > latest {
			if e.replicaIdentityCleanupDueLocked() {
				e.compactDiskHeadLocked()
			}
			return false, nil
		}
	}
	for _, part := range parts {
		part.acquire()
	}
	defer func() {
		for _, part := range parts {
			part.release()
		}
	}()
	h.replicaTrim.dirty = false
	ids := e.partLedReplicaTrimIDs(ctx, parts)
	rebuild, complete, err := e.trimReplicaBatchesLocked(ctx, parts, ids)
	if canStamp && complete && err == nil && !rebuild && e.head == h && !h.replicaTrim.dirty {
		h.replicaTrim.remember(e.indexVersion, e.generation.Term, parts)
	}
	return rebuild, err
}

func copyReplicaProofRows(dst []replicaSampleProof, buf *sampleBuf) {
	for i, ts := range buf.ts {
		dst[i] = replicaSampleProof{timestamp: ts, value: math.Float64bits(buf.values[i]), sf: math.Float64bits(bufSF(buf, i))}
	}
}

func orderReplicaProofRows(dst []replicaSampleProof) []replicaSampleProof {
	slices.SortFunc(dst, func(a, b replicaSampleProof) int { return cmp.Compare(a.timestamp, b.timestamp) })
	n := 0
	for _, proof := range dst {
		if n > 0 && dst[n-1].timestamp == proof.timestamp {
			if dst[n-1].value != proof.value || dst[n-1].sf != proof.sf {
				dst[n-1].ambiguous = true
			}
			continue
		}
		dst[n] = proof
		n++
	}
	return dst[:n]
}

func proveReplicaTrim(ctx context.Context, parts []*part, id signal.SeriesID, proofs []replicaSampleProof,
	readers *replicaTrimReaders,
) (bool, error) {
	for _, part := range parts {
		ok, err := part.proveReplicaSamples(ctx, id, proofs, readers)
		if !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

func trimProvenReplicaSamples(buf *sampleBuf, proofs []replicaSampleProof) {
	weights := buf.weights()
	n := 0
	ordered := ascendingInt64(buf.ts)
	at := 0
	for i, ts := range buf.ts {
		if ordered {
			at = advanceReplicaProof(proofs, at, ts)
		} else {
			at = searchReplicaProof(proofs, ts)
		}
		if at < len(proofs) && proofs[at].timestamp == ts && proofs[at].seen && !proofs[at].ambiguous {
			continue
		}
		buf.ts[n], buf.values[n] = ts, buf.values[i]
		if buf.sf != nil {
			weights[n] = weights[i]
		}
		n++
	}
	buf.ts, buf.values = buf.ts[:n], buf.values[:n]
	if buf.sf != nil {
		*buf.sf = weights[:n]
	}
}

type replicaTrimScratch struct {
	ts         []int64
	values, sf []float64
}

type replicaTrimReader struct {
	desc        [3]block.ColumnDesc
	decoders    [3]*block.Decoder
	geometry    *block.Decoder
	cursor      sidxPositionCursor
	scratch     replicaTrimScratch
	block       int
	bytes       int64
	unsupported bool
}

// proveReplicaSamples retains unsupported layouts instead of guessing their coverage.
func (p *part) proveReplicaSamples(
	ctx context.Context, id signal.SeriesID, proofs []replicaSampleProof, readers *replicaTrimReaders,
) (bool, error) {
	if p.maxTime < proofs[0].timestamp || p.minTime > proofs[len(proofs)-1].timestamp || !p.mayContainDiskID(id) {
		return true, nil
	}
	entry := readers.get(p)
	var cursor sidxPositionCursor
	if entry != nil {
		cursor = entry.cursor
	}
	var rng rowRange
	var found bool
	var err error
	if index := p.index.paged; index != nil {
		if index.view.Load() == nil &&
			(!backend.RangesNatively(ctx, index.be, index.key) || len(index.fences) == 0 && index.n > indexPageEntries) {
			return false, nil
		}
		_, rng, found, err = index.lookupPositionCursor(ctx, id, indexPageEntries, &cursor)
	} else {
		rng, found, err = p.index.lookup(ctx, id)
	}
	if entry != nil {
		entry.cursor = cursor
	}
	if err != nil || !found {
		return err == nil, err
	}
	if len(p.rollup) > 0 {
		return false, nil
	}
	reader := entry
	if reader == nil {
		reader, err = readers.open(ctx, p, cursor)
		if err != nil {
			return false, err
		}
	}
	if reader.unsupported {
		return false, nil
	}
	if reader.geometry == nil {
		noteReplicaSample(proofs, reader.desc[0].ConstInt64, reader.desc[1].ConstFloat64, reader.constantSF())
		return true, nil
	}
	first, err := reader.geometry.BlockForRow(rng.start)
	if err != nil {
		return false, err
	}
	last, err := reader.geometry.BlockForRow(rng.end - 1)
	if err != nil {
		return false, err
	}
	for b := first; b <= last; b++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := reader.proveBlock(b, rng, proofs); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (r *replicaTrimReader) proveBlock(b int, rng rowRange, proofs []replicaSampleProof) error {
	lo, hi := r.geometry.BlockSpan(b)
	scratch := &r.scratch
	if r.block != b {
		if err := r.decode(b, scratch); err != nil {
			return err
		}
		r.block = b
	}
	start, end := max(rng.start, lo)-lo, min(rng.end, hi)-lo
	if start >= end {
		return nil
	}
	ordered := r.decoders[0] != nil && end-start > 1 && ascendingInt64(scratch.ts[start:end])
	at := 0
	if ordered {
		// Seek to this block instead of walking proofs belonging to earlier blocks.
		at = searchReplicaProof(proofs, scratch.ts[start])
	}
	for offset := start; offset < end; offset++ {
		ts := r.desc[0].ConstInt64
		if r.decoders[0] != nil {
			ts = scratch.ts[offset]
		}
		if ordered {
			at = advanceReplicaProof(proofs, at, ts)
		} else {
			at = searchReplicaProof(proofs, ts)
		}
		if at == len(proofs) || proofs[at].timestamp != ts {
			continue
		}
		value := r.desc[1].ConstFloat64
		if r.decoders[1] != nil {
			value = scratch.values[offset]
		}
		sf := r.constantSF()
		if r.decoders[2] != nil {
			sf = scratch.sf[offset]
		}
		markReplicaProof(&proofs[at], value, sf)
	}
	return nil
}

func noteReplicaSample(proofs []replicaSampleProof, ts int64, value, sf float64) {
	at := searchReplicaProof(proofs, ts)
	if at < len(proofs) && proofs[at].timestamp == ts {
		markReplicaProof(&proofs[at], value, sf)
	}
}

func searchReplicaProof(proofs []replicaSampleProof, ts int64) int {
	at, _ := slices.BinarySearchFunc(proofs, ts, func(p replicaSampleProof, t int64) int { return cmp.Compare(p.timestamp, t) })
	return at
}

func advanceReplicaProof(proofs []replicaSampleProof, at int, ts int64) int {
	for at < len(proofs) && proofs[at].timestamp < ts {
		at++
	}
	return at
}

func markReplicaProof(proof *replicaSampleProof, value, sf float64) {
	if proof.value != math.Float64bits(value) || proof.sf != math.Float64bits(sf) {
		proof.ambiguous = true
		return
	}
	proof.seen = true
}

var replicaTrimColumns = [...]string{colTs, colValue, colSF}

func planReplicaTrimReader(ctx context.Context, p *part) (*replicaTrimReader, error) {
	r := &replicaTrimReader{block: -1}
	for i, name := range replicaTrimColumns {
		if name == colSF && !p.hasSF {
			r.desc[i] = block.ColumnDesc{Const: true, ConstFloat64: 1}
			continue
		}
		desc, ok := p.reader.ColumnDescByName(name)
		if !ok {
			return nil, errors.Wrap(block.ErrCorrupt, "missing replica coverage column")
		}
		r.desc[i] = desc
		if desc.Const {
			continue
		}
		retained, opening, ok := p.reader.ScanBound(ctx, name, 0)
		remaining := int64(maxReplicaTrimWorkspace) - r.bytes
		if !ok || retained < 0 || opening < 0 || retained > remaining || opening > remaining-retained {
			r.unsupported, r.bytes = true, 0
			break
		}
		r.bytes += retained + opening
	}
	return r, nil
}

func (r *replicaTrimReader) open(ctx context.Context, p *part) error {
	if r.unsupported {
		return nil
	}
	for i, name := range replicaTrimColumns {
		if r.desc[i].Const {
			continue
		}
		decoder, err := p.reader.OpenColumnScan(ctx, name, 0)
		if err != nil {
			r.close()
			return err
		}
		r.decoders[i] = decoder
		if r.geometry == nil {
			r.geometry = decoder
		}
	}
	return nil
}

func (r *replicaTrimReader) constantSF() float64 { return r.desc[2].ConstFloat64 }

func (r *replicaTrimReader) decode(b int, scratch *replicaTrimScratch) error {
	lo, hi := r.geometry.BlockSpan(b)
	for _, decoder := range r.decoders {
		if decoder == nil {
			continue
		}
		if b >= decoder.NumBlocks() {
			return errors.Wrap(block.ErrCorrupt, "replica coverage block count")
		}
		a, z := decoder.BlockSpan(b)
		if a != lo || z != hi {
			return errors.Wrap(block.ErrCorrupt, "replica coverage block geometry")
		}
	}
	var err error
	if d := r.decoders[0]; d != nil {
		scratch.ts, err = d.DecodeInt64Into(b, scratch.ts[:0])
		if err != nil {
			return err
		}
	}
	if d := r.decoders[1]; d != nil {
		scratch.values, err = d.DecodeFloat64Into(b, scratch.values[:0])
		if err != nil {
			return err
		}
	}
	if d := r.decoders[2]; d != nil {
		scratch.sf, err = d.DecodeFloat64Into(b, scratch.sf[:0])
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *replicaTrimReader) close() {
	for _, decoder := range r.decoders {
		_ = decoder.Close()
	}
}
