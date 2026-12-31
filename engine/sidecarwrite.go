package engine

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/signal"
)

func (p *partStreamWriter) sidecarWorkspace() (int64, bool) {
	if !backend.StreamsWrites(p.e.cfg.Backend) {
		return 0, false
	}
	var largest int64
	for _, key := range []string{sidxKey(p.prefix), watermark.Key(p.prefix), statsKey(p.prefix)} {
		n, known := backend.WriterMemory(p.e.cfg.Backend, key)
		if !known {
			return 0, false
		}
		largest = max(largest, n)
	}
	return buildbudget.Add(largest, sidecar.ScratchBytes+256), true
}

func (p *partStreamWriter) writeSeriesSidecars(ctx context.Context) error {
	if p.sidecarWriterBytes == 0 {
		return p.writeBufferedSeriesSidecars(ctx)
	}
	if p.e.uses64BitMetricIDs() && p.indexOnly {
		if err := p.writeAssignedSampleIndex(ctx); err != nil {
			return err
		}
		return p.writeSampleMetadata(ctx, make([]byte, 0, 32))
	}
	if p.referencePlan.refs != nil {
		crc, err := p.writeCompactSidx(ctx)
		if err != nil {
			return err
		}
		p.indexCRC, p.haveIndexCRC = crc, true
		return p.writeSampleMetadata(ctx, nil)
	}
	if needed, known := p.sidecarWorkspace(); !known || needed > p.sidecarWriterBytes {
		return errors.New("engine: sidecar writer workspace changed")
	}
	var scratch [32]byte
	header := binary.BigEndian.AppendUint32(scratch[:0], sidxMagic)
	version, width := p.outputSeriesIndexShape()
	header = append(header, version)
	header = binary.AppendUvarint(header, uint64(len(p.runs)))
	header = binary.AppendUvarint(header, uint64(p.rows))
	crc, err := p.writeSidxEntries(ctx, header, width)
	if err != nil {
		return err
	}
	p.indexCRC, p.haveIndexCRC = crc, true
	return p.writeSampleMetadata(ctx, scratch[:0])
}

func (p *partStreamWriter) writeBufferedSeriesSidecars(ctx context.Context) error {
	var crc [4]byte
	switch {
	case p.e.uses64BitMetricIDs() && p.indexOnly:
		if err := p.writeAssignedSampleIndex(ctx); err != nil {
			return err
		}
		crc = p.indexCRC
	case p.referencePlan.refs != nil:
		var err error
		crc, err = p.writeCompactSidx(ctx)
		if err != nil {
			return err
		}
	default:
		index := encodeSeriesIndexRuns(p.runs)
		if err := backend.WriteDeferred(ctx, p.e.cfg.Backend, sidxKey(p.prefix), index); err != nil {
			return err
		}
		crc = [4]byte(index[len(index)-4:])
	}
	p.indexCRC, p.haveIndexCRC = crc, true
	if err := p.writeBufferedCoverage(ctx); err != nil {
		return err
	}
	if p.e.cfg.SeparateSeries && p.hasExactStats() {
		return p.writeBufferedPagedStats(ctx)
	}
	if p.hasExactStats() {
		return backend.WriteDeferred(ctx, p.e.cfg.Backend, statsKey(p.prefix), encodeSeriesStatsEntries(len(p.runs), p.runIDAt, p.stats))
	}
	return nil
}

func (p *partStreamWriter) writeAssignedSampleIndex(ctx context.Context) error {
	crc, err := writeAssignedSidxEntries(ctx, p.e.cfg.Backend, p.prefix, len(p.runs), func(i int) assignedMetricRun {
		run := p.runs[i]
		return assignedMetricRun{id: signal.MetricSeriesID(run.Value.Lo), rows: uint32(run.Count)}
	})
	if err != nil {
		return err
	}
	p.indexCRC, p.haveIndexCRC = crc, true
	return nil
}

func (p *partStreamWriter) writeSidxEntries(ctx context.Context, header []byte, width int) ([4]byte, error) {
	if p.sidxRows.enabled() {
		return p.writeSidxRows(ctx, header)
	}
	start := 0
	return sidecar.WriteWithCRC(ctx, p.e.cfg.Backend, sidxKey(p.prefix), header, len(p.runs), width, func(dst []byte, i int) []byte {
		r := p.runs[i]
		dst = binary.BigEndian.AppendUint64(dst, r.Value.Hi)
		dst = binary.BigEndian.AppendUint64(dst, r.Value.Lo)
		if width == sidxEntryW {
			dst = binary.BigEndian.AppendUint32(dst, uint32(start))
			start += r.Count
		}
		return dst
	})
}

func (p *partStreamWriter) writeSampleMetadata(ctx context.Context, scratch []byte) error {
	if p.ordinal != nil {
		return p.finishOrdinalMetadata(ctx)
	}
	if p.meta != nil {
		return p.writeSpoolSidecars(ctx, scratch[:0])
	}
	if err := watermark.WriteEntries(ctx, p.e.cfg.Backend, watermark.Key(p.prefix), len(p.runs), p.watermarkAt); err != nil {
		return err
	}
	if p.e.cfg.SeparateSeries && p.hasExactStats() {
		return p.writeBufferedPagedStats(ctx)
	}
	if p.hasExactStats() {
		header := binary.BigEndian.AppendUint32(scratch[:0], statsMagic)
		header = binary.AppendUvarint(header, uint64(len(p.runs)))
		return sidecar.Write(ctx, p.e.cfg.Backend, statsKey(p.prefix), header, len(p.runs),
			16+binary.MaxVarintLen64+3*8, func(dst []byte, i int) []byte {
				return appendSeriesStats(dst, p.runs[i].Value, p.stats[i])
			})
	}
	return nil
}

func (p *partStreamWriter) writeBufferedPagedStats(ctx context.Context) error {
	manifest, err := p.sampleManifestDigest(ctx)
	if err != nil {
		return err
	}
	binding := bindOrdinalMetadata(manifest, p.indexCRC)
	stats, err := openStatsPageWriter(ctx, p.e.cfg.Backend, statsKey(p.prefix))
	if err != nil {
		return err
	}
	defer stats.Abort()
	for i, stat := range p.stats {
		if err := stats.append(ctx, stat, p.runs[i].Count); err != nil {
			return err
		}
	}
	return stats.commit(ctx, binding, len(p.runs))
}

func (p *partStreamWriter) bufferedOrdinalCoverage() bool {
	return p.indexOnly && (p.e.cfg.SharedSeriesBackend || p.e.uses64BitMetricIDs()) && p.sidecarWriterBytes == 0
}

func (p *partStreamWriter) writeBufferedCoverage(ctx context.Context) error {
	var marks []byte
	if p.bufferedOrdinalCoverage() {
		manifest, err := p.sampleManifestDigest(ctx)
		if err != nil {
			return err
		}
		marks = watermark.AppendPagedOrdinal(nil, p.covered, bindOrdinalMetadata(manifest, p.indexCRC))
	} else {
		marks = watermark.EncodeEntries(nil, len(p.runs), p.watermarkAt)
	}
	return backend.WriteDeferred(ctx, p.e.cfg.Backend, watermark.Key(p.prefix), marks)
}

func (p *partStreamWriter) outputSeriesIndexShape() (version byte, width int) {
	if p.sidxRows.enabled() {
		return sidxPackedRowsVersion, sidxIDBytes
	}
	if p.indexOnly && p.sidecarWriterBytes > 0 && len(p.runs) == p.rows {
		return sidxSingletonVersion, sidxIDBytes
	}
	return sidxVersion, sidxEntryW
}

func (p *partStreamWriter) writeSpoolSidecars(ctx context.Context, scratch []byte) error {
	r, err := p.openSeriesMetadata(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	buf := bufio.NewReaderSize(r, metadataSpoolBuffer)
	if err := watermark.WriteCheckedEntries(ctx, p.e.cfg.Backend, watermark.Key(p.prefix), len(p.runs),
		func(i int) (watermark.Entry, error) {
			covered, _, err := readSeriesMetadata(buf)
			return watermark.Entry{ID: u128ToID(p.runs[i].Value), Max: covered}, err
		}); err != nil {
		return err
	}
	if !p.hasExactStats() {
		return nil
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf.Reset(r)
	if p.e.cfg.SeparateSeries {
		manifest, err := p.sampleManifestDigest(ctx)
		if err != nil {
			return err
		}
		stats, err := openStatsPageWriter(ctx, p.e.cfg.Backend, statsKey(p.prefix))
		if err != nil {
			return err
		}
		defer stats.Abort()
		for _, run := range p.runs {
			_, agg, err := readSeriesMetadata(buf)
			if err != nil {
				return err
			}
			if err := stats.append(ctx, agg, run.Count); err != nil {
				return err
			}
		}
		return stats.commit(ctx, bindOrdinalMetadata(manifest, p.indexCRC), len(p.runs))
	}
	header := binary.BigEndian.AppendUint32(scratch, statsMagic)
	header = binary.AppendUvarint(header, uint64(len(p.runs)))
	return sidecar.WriteChecked(ctx, p.e.cfg.Backend, statsKey(p.prefix), header, len(p.runs),
		16+binary.MaxVarintLen64+3*8, func(dst []byte, i int) ([]byte, error) {
			_, agg, err := readSeriesMetadata(buf)
			if err != nil {
				return nil, err
			}
			return appendSeriesStats(dst, p.runs[i].Value, agg), nil
		})
}

func appendSeriesStats(dst []byte, id chunk.U128, a SeriesAgg) []byte {
	dst = binary.BigEndian.AppendUint64(dst, id.Hi)
	dst = binary.BigEndian.AppendUint64(dst, id.Lo)
	return appendStatsValues(dst, a)
}

func appendStatsValues(dst []byte, a SeriesAgg) []byte {
	dst = binary.AppendVarint(dst, int64(a.Count))
	dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(a.Sum))
	dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(a.Min))
	return binary.BigEndian.AppendUint64(dst, math.Float64bits(a.Max))
}

func (p *partStreamWriter) watermarkAt(i int) watermark.Entry {
	return watermark.Entry{ID: u128ToID(p.runs[i].Value), Max: p.covered[i]}
}
func (p *partStreamWriter) runIDAt(i int) chunk.U128 { return p.runs[i].Value }
