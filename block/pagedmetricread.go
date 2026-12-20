package block

import (
	"context"
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/obs"
)

// MetricPageRange is a nonempty half-open row range selected by the series index.
type MetricPageRange struct{ Start, End int }

// MetricPageBound sizes the selected directory pages plus private numeric frame scratch.
func (r *PartReader) MetricPageBound(ctx context.Context, name string, ranges, selected int64) (int64, bool) {
	i, ok := r.byName[name]
	if !ok {
		return 0, false
	}
	desc := r.manifest.Columns[i]
	if !desc.PagedDir || !backend.RangesNatively(ctx, r.b, columnKey(r.prefix, i)) {
		return 0, false
	}
	count := desc.Sizing.NumGranules
	touched := min(metricPages(count), ranges*2+selected/metricPageChunks)
	// Frame offsets and checksums, packed geometry, and the per-page map entry and headers.
	perPage := int64(metricPageChunks)*(16+8+16) + 1024
	packedAndRaw := 2 * compactDirBound(ColumnSizing{NumGranules: metricPageChunks, NumFrames: metricPageChunks}, desc.TimeBounds)
	frameScratch := desc.Sizing.MaxFrameBytes + 2*(desc.Sizing.MaxFrameRaw+int64(compress.OutputSlack(desc.Compress)))
	directory := metricTableBytes(count) + footerLenBytes + touched*perPage + packedAndRaw
	return directory + frameScratch + int64(desc.MaxBlockRows)*8 + (4 << 10), true
}

type selectedMetricPages struct {
	table metricPageTable
	dirs  map[int]blockDir
}

func (p *selectedMetricPages) forBlock(b int) (blockDir, int, int, error) {
	if b < 0 || b >= p.table.chunks {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "block outside metric directory")
	}
	at := b / metricPageChunks
	dir, ok := p.dirs[at]
	if !ok {
		return blockDir{}, 0, 0, errors.Wrap(ErrCorrupt, "block outside selected metric directory pages")
	}
	end, _, _ := p.table.end(at)
	return dir, b % metricPageChunks, end - p.table.row(at), nil
}

func (p *selectedMetricPages) blockAt(row int) (int, error) {
	page := p.table.pageFor(row)
	dir, ok := p.dirs[page]
	if !ok {
		return 0, errors.Wrap(ErrCorrupt, "row outside selected metric directory pages")
	}
	return page*metricPageChunks + dir.blockAt(row-p.table.row(page)), nil
}

// OpenMetricPages opens only the directory pages covering ranges in a paged numeric column.
// The returned decoder supports block geometry and typed numeric block reads.
func (r *PartReader) OpenMetricPages(ctx context.Context, name string, ranges []MetricPageRange) (*Decoder, error) {
	ctx = r.ReaderContext(ctx)
	i, ok := r.byName[name]
	if !ok || !r.manifest.Columns[i].PagedDir {
		return nil, errors.Wrap(ErrCorrupt, "missing paged metric column")
	}
	desc := r.manifest.Columns[i]
	key := columnKey(r.prefix, i)
	cr := r.columnReader(desc, nil, r.compressorFor(desc.Compress))
	chk := newDirCheck(desc, cr.limits)
	chk.dirComp = cr.comp
	size := metricTableBytes(desc.Sizing.NumGranules)
	base := desc.Bytes - desc.Sizing.DirLen - footerLenBytes
	if size >= desc.Sizing.DirLen || base <= 0 {
		return nil, errors.Wrap(ErrCorrupt, "metric directory table outside column")
	}
	timing := obs.FetchTraceFrom(ctx)
	started := timing.Start()
	defer timing.End(obs.FetchColumnOpen, started)
	raw, err := backend.ReadPageView(ctx, r.b, key, desc.Bytes-size-footerLenBytes, size+footerLenBytes)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != size+footerLenBytes ||
		int64(binary.LittleEndian.Uint32(raw[size:])) != desc.Sizing.DirLen {
		return nil, errors.Wrap(ErrCorrupt, "metric paged column footer")
	}
	table, err := openMetricTable(raw[:size], base, chk)
	if err != nil {
		return nil, err
	}
	src := &frameSource{ctx: ctx, b: r.b, key: key, timing: timing}
	p := &selectedMetricPages{table: table, dirs: make(map[int]blockDir)}
	for _, rng := range ranges {
		if rng.Start < 0 || rng.End > table.rows || rng.Start >= rng.End {
			return nil, errors.Wrap(ErrCorrupt, "invalid metric page selection")
		}
		for page, last := table.pageFor(rng.Start), table.pageFor(rng.End-1); page <= last; page++ {
			if _, ok := p.dirs[page]; ok {
				continue
			}
			if err := table.checkExtent(page, chk); err != nil {
				return nil, err
			}
			_, _, end := table.end(page)
			off := table.dir(page)
			packed, err := backend.ReadPageView(ctx, r.b, key, base+off, end-off)
			if err != nil {
				return nil, err
			}
			dir, err := table.decode(page, packed, chk)
			if err != nil {
				return nil, err
			}
			dir.src, dir.col = src, name
			p.dirs[page] = dir
		}
	}
	return &Decoder{
		rows: table.rows, kind: desc.Kind, codec: desc.Codec, i64: cr.int64Decoder(),
		f64: cr.float64Decoder(), streams: newBlockStreams(blockDir{blockRows: desc.MaxBlockRows}, cr.comp), paged: p, activePage: -1,
	}, nil
}

func (d *Decoder) useMetricPage(b int) (local, rows int, err error) {
	dir, local, rows, err := d.paged.forBlock(b)
	if err != nil {
		return 0, 0, err
	}
	if page := b / metricPageChunks; page != d.activePage {
		d.streams.dir, d.streams.frame, d.activePage = dir, -1, page
	}
	return local, rows, nil
}

func decodePagedMetricChunk[T any](d *Decoder, b int, dst []T, decode decodeFunc[T]) ([]T, error) {
	local, rows, err := d.useMetricPage(b)
	if err != nil {
		return nil, err
	}
	return decodeOneBlockInto(&d.streams, rows, local, dst, decode)
}
