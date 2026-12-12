package recordengine

import (
	"context"
	"encoding/binary"
	"hash/crc32"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/index/bloom"
)

const (
	granuleBloomVersion = 1
	granuleBloomHeader  = 5 // version and total length.
	granuleBloomCRC     = 4
	granuleBloomMaxSize = 2 << 20
	granuleBloomMaxKeys = 32 << 10
	// Retained encoding, old capacity during growth, and token and filter scratch.
	granuleBloomWorkspace = 6 << 20
	// A flush may fall back to its original builder when the part accumulator fills.
	flushBloomMaxKeys       = 64 << 10
	flushBloomPairWorkspace = 3 << 20
)

var granuleBloomChecksum = crc32.MakeTable(crc32.Castagnoli)

func granuleBloomKey(prefix, column string) string {
	return prefix + "/granule-bloom-" + column + ".bin"
}

func granuleBloomColumnKey(prefix, column string, mode BloomMode) string {
	if mode == BloomAttrs {
		prefix = attributeBloomPrefix(prefix)
	}
	return granuleBloomKey(prefix, column)
}

// granuleBloomWriter holds a bounded prefix of the column's granule filters. A large
// vocabulary can leave a granule unindexed, and a large index can omit the column's tail.
type granuleBloomWriter struct {
	mode      BloomMode
	tok       tokenizer
	pairs     hashPairs
	data      []byte
	granules  int
	full      bool
	part      *columnSink
	partRows  int
	partLimit int
	pages     *bloomPagesWriter
	partOnly  bool
	rate      float64
	filter    []byte
	indexed   bool
	reuse     *mergeGranuleBlooms
}

func supportsGranuleBloom(col Column) bool {
	return supportsGranuleEquality(col) || supportsDictionaryGranuleBloom(col)
}

func supportsGranuleEquality(col Column) bool {
	return col.GranuleEquality && col.Bloom == BloomEquality && col.Codec == chunk.CodecBytesRaw
}

func supportsDictionaryGranuleBloom(col Column) bool {
	return col.Codec == chunk.CodecDict && (col.Bloom == BloomFullText || col.Bloom == BloomAttrs)
}

func newGranuleBloomWriter(col Column) *granuleBloomWriter {
	if supportsDictionaryGranuleBloom(col) {
		return &granuleBloomWriter{mode: col.Bloom}
	}
	return nil
}

func (w *granuleBloomWriter) observeRaw(blob []byte, offsets []int32) {
	clear(w.pairs.slots)
	w.pairs.n, w.pairs.zero = 0, false
	for i := 1; i < len(offsets); i++ {
		value := blob[offsets[i-1]:offsets[i]]
		n := w.observeValue(value)
		w.part.account(len(value), n, 1)
	}
	w.encodeGranule(len(offsets) - 1)
}

func (w *granuleBloomWriter) observe(rows int, values [][]byte, counts []uint64) {
	w.partRows += rows
	if w.full || w.partOnly {
		if w.partLimit > 0 {
			w.part.bloom = nil
			return
		}
		if w.part != nil && (w.part.bloom != nil || w.part.keys != nil) {
			for i, v := range values {
				n := w.part.observe(v)
				w.part.account(len(v), n, int(counts[i]))
			}
		}
		return
	}
	if w.reuse != nil {
		if f := w.reuse.take(rows); len(f) != 0 {
			w.pages.append(rows, f)
			w.indexed = true
			w.granules++
			return
		}
	}
	clear(w.pairs.slots)
	w.pairs.n, w.pairs.zero = 0, false
	if w.part != nil {
		w.tok.keys = w.part.keys
		w.tok.keyBytes = 0
	}
	for i, v := range values {
		if w.pairs.n >= granuleBloomMaxKeys && w.part == nil {
			break
		}
		n := w.observeValue(v)
		if w.part != nil {
			w.part.account(len(v), n, int(counts[i]))
		}
	}
	if w.part != nil {
		w.part.keyBytes += w.tok.keyBytes
	}
	w.encodeGranule(rows)
}

func (w *granuleBloomWriter) observeValue(value []byte) uint32 {
	var part *bloomAccum
	if w.part != nil {
		part = w.part.bloom
	}
	var n uint32
	w.tok.tokens(w.mode, value, func(token []byte) {
		n++
		if part != nil && w.partLimit > 0 && part.pairs.n >= w.partLimit {
			w.part.bloom, part = nil, nil
		}
		addGranule := w.pairs.n < granuleBloomMaxKeys
		if part == nil && !addGranule {
			return
		}
		h1, h2 := bloom.Hashes(token)
		if addGranule {
			w.pairs.add(h1, h2)
		}
		if part != nil {
			part.tokenHashed(token, h1, h2)
		}
	})
	return n
}

func (w *granuleBloomWriter) encodeGranule(rows int) {
	var f *bloom.Filter
	filterBytes := 0
	rate := w.rate
	if !(rate > 0 && rate < 1) {
		rate = falsePositiveRate(w.mode)
	}
	items := w.pairs.n + 1
	if w.pairs.n < granuleBloomMaxKeys &&
		(w.pages == nil || bloom.Bits(items, rate)/8+1+2*binary.MaxVarintLen64+4 <= granuleBloomDecodeSpace) {
		f = bloom.New(items, rate)
		filterBytes = f.EncodedBytes()
	}
	if w.pages != nil {
		w.filter = w.filter[:0]
		if f != nil && filterBytes <= granuleBloomDecodeSpace {
			w.pairs.each(f.AddHashes)
			w.filter = f.Encode(w.filter)
			w.indexed = true
		}
		w.pages.append(rows, w.filter)
		w.granules++
		return
	}
	if w.data == nil {
		w.data = make([]byte, granuleBloomHeader)
	}
	if len(w.data)+binary.MaxVarintLen64+4+filterBytes+granuleBloomCRC > granuleBloomMaxSize {
		w.full = true
		return
	}
	w.data = binary.AppendUvarint(w.data, uint64(rows))
	start := len(w.data)
	w.data = binary.LittleEndian.AppendUint32(w.data, 0)
	if f != nil {
		w.pairs.each(f.AddHashes)
		w.data = f.Encode(w.data)
		binary.LittleEndian.PutUint32(w.data[start:], uint32(len(w.data)-start-4))
	}
	w.granules++
}

func (w *granuleBloomWriter) residentBytes() int64 {
	if w == nil {
		return 0
	}
	n := int64(cap(w.data)+cap(w.filter)) + int64(cap(w.pairs.slots))*16 + int64(cap(w.tok.attrs))*keyEntryBytes +
		int64(cap(w.tok.token))
	if w.pages != nil {
		n += int64(cap(w.pages.page) + 2*cap(w.pages.directory))
	}
	if w.reuse != nil {
		n += int64(cap(w.reuse.reader.dir) + cap(w.reuse.reader.page))
	}
	return n
}

func (w *granuleBloomWriter) write(ctx context.Context, b backend.Backend, prefix, column string) error {
	if w == nil || w.granules < 2 {
		return nil
	}
	return backend.WriteDeferred(ctx, b, granuleBloomColumnKey(prefix, column, w.mode), finishGranuleBloom(w.data))
}

func finishGranuleBloom(data []byte) []byte {
	data[0] = granuleBloomVersion
	binary.LittleEndian.PutUint32(data[1:], uint32(len(data)+granuleBloomCRC))
	return binary.LittleEndian.AppendUint32(data, crc32.Checksum(data, granuleBloomChecksum))
}

func writeGranuleBlooms(ctx context.Context, b backend.Backend, prefix string, schema *Schema, filters []*granuleBloomWriter) error {
	for k, granule := range filters {
		name := schema.byteColumn(k).Name
		if err := granule.write(ctx, b, prefix, name); err != nil {
			return errors.Wrapf(err, "write granule bloom %q", name)
		}
	}
	return nil
}
