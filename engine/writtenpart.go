package engine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/readerpool"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/signal"
)

func (p *partStreamWriter) writeSamplePart(ctx context.Context) error {
	b := p.e.cfg.Backend
	if !p.indexOnly || b.IsEphemeral() || !backend.IsNodeLocal(b) {
		return block.WriteStreamPartWithScratch(ctx, b, p.prefix, p.w, p.buildScratch)
	}
	r, err := block.WriteBoundStreamPart(ctx, b, p.prefix, p.w, p.buildScratch, p.e.readCompressors)
	p.writtenReader = r
	return err
}

func (p *partStreamWriter) sampleManifestDigest(ctx context.Context) ([32]byte, error) {
	if p.writtenReader != nil {
		return p.writtenReader.ManifestDigest(), nil
	}
	if p.manifestDigest == ([32]byte{}) {
		digest, err := block.BindManifest(ctx, p.e.cfg.Backend, p.prefix)
		if err != nil {
			return [32]byte{}, err
		}
		p.manifestDigest = digest
	}
	return p.manifestDigest, nil
}

func (p *partStreamWriter) openSamplePart(ctx context.Context) (*part, error) {
	e, r := p.e, p.writtenReader
	b := e.cfg.Backend
	if len(p.referencePlan.handles) != 0 {
		ctx = context.WithValue(ctx, compactSidxRootsKey{}, p.referencePlan.handles)
	}
	if r == nil {
		return e.openPart(ctx, p.prefix)
	}
	variable, shared, err := variableMetricSchema(r)
	if err != nil {
		return nil, err
	}
	idx, err := p.openWrittenSampleIndex(ctx, b, r)
	if err != nil {
		return nil, err
	}
	p.writtenReader = nil
	return newSamplePart(ctx, b, p.prefix, r, idx, e.cfg.Obs.Corruption, variable, shared), nil
}

func (p *partStreamWriter) openWrittenSampleIndex(ctx context.Context, b backend.Backend, r *block.PartReader) (partIndex, error) {
	key := sidxKey(p.prefix)
	n := len(p.runs)
	if r.Manifest().RequiresMetricReferences() || r.Manifest().RequiresAssignedMetricIDs() ||
		!p.haveIndexCRC || n < indexPageEntries*2 || !backend.RangesNatively(ctx, b, key) {
		return openSamplePartIndex(ctx, b, p.prefix, r, p.e.cfg.Obs.Corruption)
	}

	version, width := p.outputSeriesIndexShape()
	var counts [2 * binary.MaxVarintLen64]byte
	hdr := binary.AppendUvarint(counts[:0], uint64(n))
	hdr = binary.AppendUvarint(hdr, uint64(p.rows))
	offset := int64(5 + len(hdr))
	size := int64(n) * int64(width)
	if p.sidxRows.enabled() {
		size = int64(len(p.sidxRows.dir)) + int64(p.sidxRows.payloadLen)
	}
	verified, err := verifyWrittenSeriesIndex(ctx, b, key, offset+size, p.indexCRC)
	if err != nil {
		if errors.Is(err, errSidxCorrupt) {
			err = errors.Wrapf(block.ErrCorrupt, "primary series index: %v", err)
		}
		return partIndex{}, err
	}
	if !verified {
		return openSamplePartIndex(ctx, b, p.prefix, r, p.e.cfg.Obs.Corruption)
	}
	paged, err := writtenPagedIndex(b, key, p.runs, r.RowCount(), offset, version == sidxSingletonVersion, p.indexCRC)
	if err != nil {
		return partIndex{}, errors.Wrapf(block.ErrCorrupt, "primary series index: %v", err)
	}
	paged.packedRows = p.sidxRows
	digest := bindOrdinalMetadata(r.ManifestDigest(), paged.crc)
	if err := readSeriesReference(ctx, r, b, p.prefix, digest); err != nil {
		return partIndex{}, errors.Join(errSharedSeriesReference, err)
	}
	if readerpool.Supported(b) {
		paged.readContext = r.ReaderContext
	}
	return partIndex{paged: paged}, nil
}

// verifyWrittenSeriesIndex checks the stored bytes against the writer's CRC with bounded scratch.
func verifyWrittenSeriesIndex(ctx context.Context, b backend.Backend, key string, size int64, want [4]byte) (bool, error) {
	r, supported, err := backend.OpenReader(ctx, b, key)
	if err != nil || !supported {
		return false, err
	}
	defer func() { _ = r.Close() }()
	if r.Size() != size+int64(len(want)) {
		return false, errors.Wrap(errSidxCorrupt, "length differs from writer")
	}
	buf := make([]byte, sidecar.ScratchBytes)
	var crc uint32
	for size > 0 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		window := buf[:min(size, int64(len(buf)))]
		if _, err := io.ReadFull(r, window); err != nil {
			return false, errors.Wrap(err, "read written series index")
		}
		crc = crc32.Update(crc, sidxCRC, window)
		size -= int64(len(window))
	}
	var stored [4]byte
	if _, err := io.ReadFull(r, stored[:]); err != nil {
		return false, errors.Wrap(err, "read written series index checksum")
	}
	if stored != want || crc != binary.BigEndian.Uint32(want[:]) {
		return false, errors.Wrap(errSidxCorrupt, "checksum differs from writer")
	}
	return true, nil
}

func writtenPagedIndex(
	b backend.Backend, key string, runs []chunk.U128Run, total int, offset int64, singletons bool, crc [4]byte,
) (*pagedIndex, error) {
	n := len(runs)
	idx := &pagedIndex{
		be: b, key: key, n: n, total: total, offset: offset, crc: crc, singletons: singletons, bounded: true,
		first: u128ToID(runs[0].Value), last: u128ToID(runs[n-1].Value),
		fences: make([]signal.SeriesID, (n+sparseIndexPageEntries-1)/sparseIndexPageEntries),
	}
	var rows int
	var previous signal.SeriesID
	for i, run := range runs {
		id := u128ToID(run.Value)
		if run.Count <= 0 || run.Count > total-rows || singletons && run.Count != 1 || i > 0 && previous.Compare(id) >= 0 {
			return nil, errors.Wrap(errSidxCorrupt, "invalid written series runs")
		}
		if i%sparseIndexPageEntries == 0 {
			idx.fences[i/sparseIndexPageEntries] = id
		}
		idx.maxRows = max(idx.maxRows, run.Count)
		rows += run.Count
		previous = id
	}
	if rows != total {
		return nil, errors.Wrap(errSidxCorrupt, "written series rows differ from manifest")
	}
	return idx, nil
}
