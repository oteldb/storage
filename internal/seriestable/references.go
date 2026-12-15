package seriestable

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/signal"
)

const referencePageIDs = 128

// ReferenceRange binds an allocation to one immutable descriptor run in canonical ID order.
type ReferenceRange struct {
	Digest [32]byte
	First  bucketindex.MetricSeriesRef
	Count  uint32
}

// ReferenceReader translates references against one pinned descriptor run until Close.
type ReferenceReader struct {
	reader *Reader
	first  bucketindex.MetricSeriesRef
	base   uint32
	page   []byte
}

// OpenReferences opens the exact dictionary named by refs.
func (r *Run) OpenReferences(ctx context.Context, refs ReferenceRange) (*ReferenceReader, error) {
	if refs.Digest != r.Digest() || refs.Count != r.Count() || refs.Count == 0 || refs.First == 0 ||
		uint64(refs.Count-1) > math.MaxUint64-uint64(refs.First) {
		return nil, errors.Wrap(ErrCorrupt, "metric reference dictionary binding")
	}
	reader, err := r.NewReader(ctx)
	if err != nil {
		return nil, err
	}
	return &ReferenceReader{reader: reader, first: refs.First}, nil
}

// ReferenceOf matches the full canonical ID and returns its assigned reference.
func (r *ReferenceReader) ReferenceOf(id signal.SeriesID) (bucketindex.MetricSeriesRef, bool, error) {
	ordinal, found, err := r.reader.ordinalOf(id)
	if err != nil || !found {
		return 0, false, err
	}
	return r.first + bucketindex.MetricSeriesRef(ordinal), true, nil
}

// ID returns the full canonical ID for ref without decoding its descriptor.
func (r *ReferenceReader) ID(ref bucketindex.MetricSeriesRef) (signal.SeriesID, error) {
	reader := r.reader
	if reader.run == nil {
		return signal.SeriesID{}, ErrClosed
	}
	if err := reader.ctx.Err(); err != nil {
		return signal.SeriesID{}, err
	}
	index := ref - r.first
	if ref < r.first || index >= bucketindex.MetricSeriesRef(reader.run.Count()) {
		return signal.SeriesID{}, errors.Wrap(ErrCorrupt, "metric series reference out of dictionary")
	}
	if reader.ids != nil {
		return reader.ids.ids[index], nil
	}
	return r.readID(uint32(index))
}

// Close releases the dictionary lease and the charged ID page scratch.
func (r *ReferenceReader) Close() error {
	r.page = nil
	return r.reader.Close()
}

func (r *ReferenceReader) readID(index uint32) (signal.SeriesID, error) {
	const runWidth = 17 // 16-byte canonical ID followed by the singleton run length.
	reader := r.reader
	run := reader.run
	base := index / referencePageIDs * referencePageIDs
	if r.base != base || len(r.page) == 0 {
		var header [binary.MaxVarintLen64]byte
		// The validated ID column begins with the compression marker and run-count varint.
		offset := 1 + int64(binary.PutUvarint(header[:], uint64(run.Count()))) + runWidth*int64(base)
		length := int64(min(referencePageIDs, run.Count()-base)) * runWidth
		ctx := run.ReaderContext(reader.ctx)
		data, err := backend.ReadAtAppend(ctx, run.idBackend, r.page[:0], run.idKey, offset, length)
		if err != nil || int64(len(data)) != length {
			r.page = r.page[:0]
			if err == nil {
				err = errors.Wrap(ErrCorrupt, "short metric reference page")
			}
			return signal.SeriesID{}, err
		}
		r.base, r.page = base, data
	}
	entry := r.page[(index-base)*runWidth:]
	if entry[16] != 1 {
		return signal.SeriesID{}, errors.Wrap(ErrCorrupt, "metric reference ID run length")
	}
	return signal.SeriesID{Hi: binary.BigEndian.Uint64(entry[:8]), Lo: binary.BigEndian.Uint64(entry[8:16])}, nil
}
