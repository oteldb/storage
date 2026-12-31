package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

const (
	statsOrdinalMagicLegacy = 0x5354414f // STAO.
	statsOrdinalMagic       = 0x53544132 // STA2, deduplicated statistics.
)

type ordinalMetadata struct {
	covered *watermark.OrdinalWriter
	stats   *sidecar.OrdinalWriter
}

func (p *partStreamWriter) ordinalWorkspace() (n int64, known bool) {
	keys := []string{watermark.Key(p.prefix)}
	if p.withStats {
		keys = append(keys, statsKey(p.prefix))
	}
	for _, key := range keys {
		bytes, known := backend.WriterMemory(p.e.cfg.Backend, key)
		if !known {
			return 0, false
		}
		n = buildbudget.Add(n, buildbudget.Add(bytes, sidecar.ScratchBytes))
	}
	return n, true
}

func (p *partStreamWriter) appendOrdinalMetadata() error {
	if len(p.covered) == 0 {
		return nil
	}
	ctx, b, m := p.metaCtx, p.e.cfg.Backend, p.ordinal
	var err error
	if m.covered == nil {
		m.covered, err = watermark.OpenOrdinalWriter(ctx, b, watermark.Key(p.prefix), p.indexOnly)
		if err != nil {
			return err
		}
	}
	var raw [binary.MaxVarintLen64 + 24]byte
	if err := m.covered.Append(ctx, p.covered[0]); err != nil {
		return err
	}
	if p.hasExactStats() {
		if m.stats == nil {
			m.stats, err = sidecar.OpenOrdinalWriter(ctx, b, statsKey(p.prefix), statsOrdinalMagic)
			if err != nil {
				return err
			}
		}
		if err := m.stats.Append(ctx, appendStatsValues(raw[:0], p.stats[0])); err != nil {
			return err
		}
	}
	p.covered, p.stats = p.covered[:0], p.stats[:0]
	return nil
}

func (p *partStreamWriter) finishOrdinalMetadata(ctx context.Context) error {
	if err := p.appendOrdinalMetadata(); err != nil {
		return err
	}
	binding, err := p.sampleManifestDigest(ctx)
	if err != nil {
		return err
	}
	crc, err := p.writtenSeriesIndexCRC(ctx)
	if err != nil {
		return err
	}
	p.indexCRC = crc
	binding = bindOrdinalMetadata(binding, crc)
	if err := p.ordinal.covered.Commit(ctx, binding, len(p.runs)); err != nil {
		return err
	}
	if p.ordinal.stats != nil && p.hasExactStats() {
		return p.ordinal.stats.Commit(ctx, binding, len(p.runs))
	}
	return nil
}

func (p *partStreamWriter) writtenSeriesIndexCRC(ctx context.Context) ([4]byte, error) {
	if p.haveIndexCRC {
		return p.indexCRC, nil
	}
	var header [2 * binary.MaxVarintLen64]byte
	raw := binary.AppendUvarint(header[:0], uint64(len(p.runs)))
	raw = binary.AppendUvarint(raw, uint64(p.rows))
	_, width := p.outputSeriesIndexShape()
	offset := int64(5+len(raw)) + int64(len(p.runs))*int64(width)
	crc, err := backend.ReadAt(ctx, p.e.cfg.Backend, sidxKey(p.prefix), offset, 4)
	if err != nil {
		return [4]byte{}, err
	}
	if len(crc) != 4 {
		return [4]byte{}, errors.Wrap(errSidxCorrupt, "missing index binding")
	}
	return [4]byte(crc), nil
}

func (p *part) decodePartStats(ctx context.Context, raw []byte) (map[signal.SeriesID]SeriesAgg, error) {
	if len(raw) < 4 {
		return nil, errStatsCorrupt
	}
	switch binary.BigEndian.Uint32(raw) {
	case statsOrdinalMagic:
	case statsOrdinalMagicLegacy:
		return nil, errStatsUnverified
	default:
		return decodeSeriesStats(raw)
	}
	body, err := p.ordinalStatsBody(raw)
	if err != nil {
		return nil, err
	}
	n := p.index.seriesCount()
	out := make(map[signal.SeriesID]SeriesAgg, n)
	ids := p.diskRowIDs(ctx)
	for ids.Next() {
		var stat SeriesAgg
		body, stat, err = nextSeriesStat(body)
		if err != nil {
			return nil, err
		}
		out[ids.At()] = stat
	}
	if err := ids.Err(); err != nil {
		return nil, err
	}
	if len(body) != 0 || len(out) != n {
		return nil, errStatsCorrupt
	}
	return out, nil
}

func (p *part) ordinalStatsBody(raw []byte) ([]byte, error) {
	n := p.index.seriesCount()
	body, err := sidecar.OrdinalBody(raw, p.ordinalMetadataBinding(), n)
	if err != nil || n > len(body)/25 {
		return nil, errStatsCorrupt
	}
	return body, nil
}

// selectedOrdinalStats walks the checksummed record stream in SIDX order. Only selected
// IDs need index lookups and map entries. The counts are variable-width, so retain no offsets.
func (p *part) selectedOrdinalStats(ctx context.Context, raw []byte, ids []signal.SeriesID) (map[signal.SeriesID]SeriesAgg, error) {
	body, err := p.ordinalStatsBody(raw)
	if err != nil {
		return nil, err
	}
	n := p.index.seriesCount()
	out := make(map[signal.SeriesID]SeriesAgg, min(n, len(ids)))
	var cursor sidxPositionCursor
	next := 0
	for _, id := range ids {
		pos, found, err := cursor.position(ctx, p.index, id)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if pos < next || pos >= n {
			return nil, errStatsCorrupt
		}
		for next < pos {
			body = skipSeriesStat(body)
			if body == nil {
				return nil, errStatsCorrupt
			}
			next++
		}
		var stat SeriesAgg
		body, stat, err = nextSeriesStat(body)
		if err != nil {
			return nil, err
		}
		out[id] = stat
		next++
	}
	for ; next < n; next++ {
		body = skipSeriesStat(body)
		if body == nil {
			return nil, errStatsCorrupt
		}
	}
	if len(body) != 0 {
		return nil, errStatsCorrupt
	}
	return out, nil
}

func (p *part) openPartWatermarks(ctx context.Context) (*watermark.Reader, error) {
	return watermark.OpenBoundReader(ctx, p.be, watermark.Key(p.prefix), p.index.seriesCount(), p.ordinalMetadataBinding())
}

func (p *part) decodeOrdinalWatermarks(ctx context.Context, raw []byte) ([]watermark.Entry, bool) {
	n := p.index.seriesCount()
	out := make([]watermark.Entry, 0, n)
	ids := p.diskRowIDs(p.reader.ReaderContext(ctx))
	err := watermark.VisitOrdinal(raw, p.ordinalMetadataBinding(), n, func(covered int64) bool {
		if !ids.Next() {
			return false
		}
		out = append(out, watermark.Entry{ID: ids.At(), Max: covered})
		return true
	})
	return out, err == nil && len(out) == n && !ids.Next() && ids.Err() == nil
}

// Bind both the manifest and the exact checked index that determines the row ordinals.
func bindOrdinalMetadata(manifest [32]byte, crc [4]byte) [32]byte {
	var raw [36]byte
	copy(raw[:32], manifest[:])
	copy(raw[32:], crc[:])
	return sha256.Sum256(raw[:])
}

func (p *part) ordinalMetadataBinding() [32]byte {
	var crc [4]byte
	if p.index.paged != nil {
		crc = p.index.paged.crc
	} else {
		// A missing or corrupt SIDX is reconstructed from the series column by openPart.
		// Hash the reconstructed entries without allocating the encoded sidecar.
		var scratch [32]byte
		raw := binary.BigEndian.AppendUint32(scratch[:0], sidxMagic)
		raw = append(raw, sidxVersion)
		raw = binary.AppendUvarint(raw, uint64(len(p.index.ids)))
		raw = binary.AppendUvarint(raw, uint64(p.reader.RowCount()))
		sum := crc32.Checksum(raw, sidxCRC)
		for i, id := range p.index.ids {
			raw = id.AppendBinary(scratch[:0])
			raw = binary.BigEndian.AppendUint32(raw, uint32(p.index.starts[i]))
			sum = crc32.Update(sum, sidxCRC, raw)
		}
		binary.BigEndian.PutUint32(crc[:], sum)
	}
	return bindOrdinalMetadata(p.reader.ManifestDigest(), crc)
}
