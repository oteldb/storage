package block

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/compress"
)

func compactDirBound(s ColumnSizing, timeBounds bool) int64 {
	perGranule := int64(2 * binary.MaxVarintLen64)
	if timeBounds {
		perGranule += 2 * binary.MaxVarintLen64
	}
	return satAdd(3*binary.MaxVarintLen64+dirCRCBytes,
		satAdd(satMul(s.NumFrames, 2*binary.MaxVarintLen64+dirCRCBytes), satMul(s.NumGranules, perGranule)))
}

func compactDirOpenBytes(desc ColumnDesc) int64 {
	return compactDirBound(desc.Sizing, desc.TimeBounds)
}

var compactDirLZ4 = compress.NewCompressor(compress.AlgorithmLZ4, 0)

func compactDirCompressor(comp *compress.Compressor) *compress.Compressor {
	if comp != nil && comp.Algorithm() == compress.AlgorithmLZ4 {
		return comp
	}
	return compactDirLZ4
}

func parseCompactDir(dir []byte, frameBytes int64, chk dirCheck) (blockDir, error) {
	if chk.sizing == nil || chk.maxBlockRows == 0 || !chk.checked || chk.dirComp == nil || len(dir) < dirCRCBytes {
		return blockDir{}, errors.Wrap(ErrCorrupt, "invalid compact directory")
	}
	if err := chk.dirLen(len(dir)); err != nil {
		return blockDir{}, err
	}
	raw, err := unpackCompactDir(dir, compactDirBound(*chk.sizing, chk.timeBounds), chk.dirComp)
	if err != nil {
		return blockDir{}, err
	}

	sizing := *chk.sizing
	sizing.DirLen = int64(len(raw))
	chk.sizing, chk.compactDir = &sizing, false
	return parseDetachedDir(raw, frameBytes, chk)
}

func unpackCompactDir(dir []byte, bound int64, comp *compress.Compressor) ([]byte, error) {
	if len(dir) < dirCRCBytes {
		return nil, errors.Wrap(ErrCorrupt, "short compact directory")
	}
	end := len(dir) - dirCRCBytes
	if err := verifyDirCRC(dir, end); err != nil {
		return nil, err
	}
	n, k := binary.Uvarint(dir[:end])
	if k <= 0 || n < dirCRCBytes || n > uint64(bound) || n > uint64(^uint(0)>>1) {
		return nil, errors.Wrap(ErrCorrupt, "compact directory raw size")
	}
	raw, err := compactDirCompressor(comp).DecompressLimit(nil, dir[k:end], int(n))
	if err != nil {
		return nil, errors.Errorf("%w: decompress directory: %w", ErrCorrupt, err)
	}
	if len(raw) != int(n) {
		return nil, errors.Wrap(ErrCorrupt, "compact directory raw length differs")
	}
	return raw, nil
}

func packCompactDir(dst, raw []byte, comp *compress.Compressor) []byte {
	dst = binary.AppendUvarint(dst[:0], uint64(len(raw)))
	dst = compactDirCompressor(comp).Compress(dst, raw)
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst, castagnoli))
}
