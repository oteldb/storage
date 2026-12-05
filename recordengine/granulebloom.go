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
}

func supportsGranuleBloom(col Column) bool {
	return col.Codec == chunk.CodecDict && (col.Bloom == BloomFullText || col.Bloom == BloomAttrs)
}

func newGranuleBloomWriter(col Column) *granuleBloomWriter {
	if supportsGranuleBloom(col) {
		return &granuleBloomWriter{mode: col.Bloom}
	}
	return nil
}

func (w *granuleBloomWriter) observe(rows int, values [][]byte, counts []uint64) {
	w.partRows += rows
	if w.full {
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
	if w.pairs.n < granuleBloomMaxKeys {
		f = bloom.New(w.pairs.n+1, falsePositiveRate(w.mode))
		filterBytes = f.EncodedBytes()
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
	return int64(cap(w.data)) + int64(cap(w.pairs.slots))*16 + int64(cap(w.tok.attrs))*keyEntryBytes +
		int64(cap(w.tok.text)+cap(w.tok.token))
}

func (w *granuleBloomWriter) write(ctx context.Context, b backend.Backend, prefix, column string) error {
	if w == nil || w.granules < 2 {
		return nil
	}
	w.data[0] = granuleBloomVersion
	binary.LittleEndian.PutUint32(w.data[1:], uint32(len(w.data)+granuleBloomCRC))
	w.data = binary.LittleEndian.AppendUint32(w.data, crc32.Checksum(w.data, granuleBloomChecksum))
	return backend.WriteDeferred(ctx, b, granuleBloomKey(prefix, column), w.data)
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
