package recordengine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/oteldb/storage/backend"
)

const (
	bloomPageBytes      = 256 << 10
	bloomDirectoryBytes = 256 << 10
	bloomDirectoryEntry = 20
	bloomDirectoryTag   = "GBP1"
)

func bloomPagesKey(prefix, column string) string {
	return prefix + "/granule-bloom-pages-" + column + ".bin"
}

func bloomDirectoryKey(prefix, column string) string {
	return prefix + "/granule-bloom-directory-" + column + ".bin"
}

// bloomPagesWriter streams pages into a private object. Publishing the directory
// last keeps an incomplete index out of the read path.
type bloomPagesWriter struct {
	backend    backend.Backend
	open       func() (backend.ObjectWriter, error)
	writer     backend.ObjectWriter
	page       []byte
	directory  []byte
	first, end int
	bytes      int64
	err        error
	full       bool
}

func (w *bloomPagesWriter) append(rows int, filter []byte) {
	if w.err != nil || w.full {
		return
	}
	if w.page == nil {
		w.page = make([]byte, granuleBloomHeader, bloomPageBytes)
	}
	need := binary.MaxVarintLen64 + 4 + len(filter) + granuleBloomCRC
	if len(w.page)+need > bloomPageBytes {
		w.flushPage()
		if w.err != nil || w.full {
			return
		}
	}
	w.page = binary.AppendUvarint(w.page, uint64(rows))
	w.page = binary.LittleEndian.AppendUint32(w.page, uint32(len(filter)))
	w.page = append(w.page, filter...)
	w.end += rows
}

func (w *bloomPagesWriter) flushPage() {
	if w.first == w.end {
		return
	}
	if len(w.directory)+bloomDirectoryEntry+len(bloomDirectoryTag)+4 > bloomDirectoryBytes {
		w.full = true
		return
	}
	if w.writer == nil {
		w.writer, w.err = w.open()
		if w.err != nil {
			return
		}
	}
	w.page = finishGranuleBloom(w.page)
	offset := w.bytes
	n, err := w.writer.Write(w.page)
	if err == nil && n != len(w.page) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.err = err
		return
	}
	w.bytes += int64(n)
	w.directory = binary.LittleEndian.AppendUint32(w.directory, uint32(w.first))
	w.directory = binary.LittleEndian.AppendUint32(w.directory, uint32(w.end))
	w.directory = binary.LittleEndian.AppendUint32(w.directory, uint32(n))
	w.directory = binary.LittleEndian.AppendUint64(w.directory, uint64(offset))
	w.page = w.page[:granuleBloomHeader]
	w.first = w.end
}

func (w *bloomPagesWriter) finish(ctx context.Context, directoryKey string, allowance int64) error {
	defer w.abort()
	if w.err == nil && !w.full {
		w.flushPage()
	}
	if w.err != nil {
		return w.err
	}
	if w.writer == nil || w.bytes+int64(len(w.directory)+len(bloomDirectoryTag)+4) > allowance {
		return nil
	}
	if err := w.writer.Commit(ctx); err != nil {
		return err
	}
	dir := append([]byte(bloomDirectoryTag), w.directory...)
	dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum(dir, granuleBloomChecksum))
	return backend.WriteDeferred(ctx, w.backend, directoryKey, dir)
}

func (w *bloomPagesWriter) abort() {
	if w != nil && w.writer != nil {
		w.writer.Abort()
	}
}
