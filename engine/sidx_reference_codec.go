package engine

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/internal/sidecar"
)

const (
	sidxReferenceVersion      byte = 4
	sidxMultiReferenceVersion byte = 5
	compactSidxRefBytes            = 8
	compactSidxWriteBytes          = compactSidxRefBytes + 4
)

type compactSidxBinding struct {
	seriestable.ReferenceRange

	root string
}

func appendCompactSidxHeader(dst []byte, n, rows int, bindings []compactSidxBinding) []byte {
	dst = binary.BigEndian.AppendUint32(dst, sidxMagic)
	version := sidxReferenceVersion
	if len(bindings) > 1 {
		version = sidxMultiReferenceVersion
	}
	dst = append(dst, version)
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = binary.AppendUvarint(dst, uint64(rows))
	if version == sidxMultiReferenceVersion {
		dst = binary.AppendUvarint(dst, uint64(len(bindings)))
	}
	for _, binding := range bindings {
		dst = binary.AppendUvarint(dst, uint64(len(binding.root)))
		dst = append(dst, binding.root...)
		dst = append(dst, binding.Digest[:]...)
		dst = binary.AppendUvarint(dst, uint64(binding.First))
		dst = binary.AppendUvarint(dst, uint64(binding.Count))
	}
	return dst
}

func readCompactSidx(raw []byte, prefix string, rows int) ([]byte, int, []compactSidxBinding, error) {
	if len(raw) < 9 || binary.BigEndian.Uint32(raw) != sidxMagic {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference index header")
	}
	version := raw[4]
	if version != sidxReferenceVersion && version != sidxMultiReferenceVersion {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference index version")
	}
	data := raw[:len(raw)-4]
	if crc32.Checksum(data, sidxCRC) != binary.BigEndian.Uint32(raw[len(raw)-4:]) {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference index checksum")
	}
	data = data[5:]
	n, width := binary.Uvarint(data)
	if width <= 0 || n == 0 || n > uint64(maxInt/sidxEntryW) {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference series count")
	}
	data = data[width:]
	total, width := binary.Uvarint(data)
	if width <= 0 || total != uint64(rows) || total > math.MaxUint32 || n > total {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference row count")
	}
	data = data[width:]
	count := uint64(1)
	if version == sidxMultiReferenceVersion {
		count, width = binary.Uvarint(data)
		const minBindingBytes = 36
		if width <= 0 || count < 2 || count > uint64(len(data)/minBindingBytes) ||
			count > sidecar.ScratchBytes/minBindingBytes {
			return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference dictionary count")
		}
		data = data[width:]
	}
	parent := prefix[:strings.LastIndex(prefix, "/")+1]
	bindings, entries, err := readCompactBindings(data, parent, int(count), n)
	if err != nil {
		return nil, 0, nil, err
	}
	entryWidth := compactSidxWidth(n == total)
	if uint64(len(entries)) != n*uint64(entryWidth) || len(raw)-4-len(entries) > sidecar.ScratchBytes-4 {
		return nil, 0, nil, errors.Wrap(errSidxCorrupt, "metric reference index size")
	}
	return entries, int(n), bindings, nil
}

func readCompactBindings(data []byte, parent string, count int, n uint64) ([]compactSidxBinding, []byte, error) {
	bindings := make([]compactSidxBinding, 0, count)
	seen := make(map[string]struct{}, count)
	var allocated uint64
	for i := range count {
		binding, rest, err := readCompactBinding(data, parent)
		if err != nil {
			return nil, nil, err
		}
		if _, ok := seen[binding.root]; ok {
			return nil, nil, errors.Wrap(errSidxCorrupt, "repeated metric reference dictionary")
		}
		if i > 0 {
			prev := bindings[i-1]
			if binding.First <= prev.First || binding.First-prev.First < bucketindex.MetricSeriesRef(prev.Count) {
				return nil, nil, errors.Wrap(errSidxCorrupt, "intersecting or unordered metric reference ranges")
			}
		}
		seen[binding.root] = struct{}{}
		bindings = append(bindings, binding)
		data = rest
		allocated += uint64(binding.Count)
	}
	if allocated < n {
		return nil, nil, errors.Wrap(errSidxCorrupt, "too few metric references")
	}
	return bindings, data, nil
}

func readCompactBinding(data []byte, parent string) (compactSidxBinding, []byte, error) {
	var binding compactSidxBinding
	rootLen, width := binary.Uvarint(data)
	if width <= 0 || len(data)-width < len(binding.Digest) ||
		rootLen > uint64(len(data)-width-len(binding.Digest)) {
		return binding, nil, errors.Wrap(errSidxCorrupt, "metric reference dictionary length")
	}
	data = data[width:]
	binding.root = string(data[:rootLen])
	root, ok := strings.CutPrefix(binding.root, parent+"s-")
	if !ok || root == "" || strings.ContainsAny(root, "/\\\x00") {
		return binding, nil, errors.Wrap(errSidxCorrupt, "metric reference root scope")
	}
	data = data[rootLen:]
	copy(binding.Digest[:], data)
	data = data[len(binding.Digest):]
	first, width := binary.Uvarint(data)
	if width <= 0 || first == 0 {
		return binding, nil, errors.Wrap(errSidxCorrupt, "metric reference range start")
	}
	data = data[width:]
	count, width := binary.Uvarint(data)
	if width <= 0 || count == 0 || count > math.MaxUint32 || count-1 > math.MaxUint64-first {
		return binding, nil, errors.Wrap(errSidxCorrupt, "metric reference range length")
	}
	binding.First, binding.Count = bucketindex.MetricSeriesRef(first), uint32(count)
	return binding, data[width:], nil
}

func compactSidxWidth(singletons bool) int {
	if singletons {
		return compactSidxRefBytes
	}
	return compactSidxWriteBytes
}
