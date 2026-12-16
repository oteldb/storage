package engine

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/signal"
)

const (
	sidxAssignedVersion    byte = 6
	sidxAssignedIDBytes         = 8
	sidxAssignedEntryBytes      = sidxAssignedIDBytes + 4
)

type assignedMetricRun struct {
	id   signal.MetricSeriesID
	rows uint32
}

func writeAssignedSidx(ctx context.Context, b backend.Backend, prefix string, runs []assignedMetricRun) ([4]byte, error) {
	return writeAssignedSidxEntries(ctx, b, prefix, len(runs), func(i int) assignedMetricRun { return runs[i] })
}

func writeAssignedSidxEntries(ctx context.Context, b backend.Backend, prefix string, count int,
	runAt func(int) assignedMetricRun,
) ([4]byte, error) {
	var total uint64
	var last signal.MetricSeriesID
	for i := range count {
		run := runAt(i)
		if run.id <= last || run.rows == 0 {
			return [4]byte{}, errors.New("engine: assigned series runs must be nonempty and ordered")
		}
		last = run.id
		total += uint64(run.rows)
		if total > math.MaxUint32 {
			return [4]byte{}, errors.New("engine: assigned series index exceeds row limit")
		}
	}
	if total == 0 {
		return [4]byte{}, errors.New("engine: empty assigned series index")
	}

	singletons := total == uint64(count)
	var scratch [5 + 2*binary.MaxVarintLen64]byte
	header := binary.BigEndian.AppendUint32(scratch[:0], sidxMagic)
	header = append(header, sidxAssignedVersion)
	header = binary.AppendUvarint(header, uint64(count))
	header = binary.AppendUvarint(header, total)
	var start uint32
	return sidecar.WriteWithCRC(ctx, b, sidxKey(prefix), header, count, sidxAssignedEntryBytes,
		func(dst []byte, i int) []byte {
			run := runAt(i)
			dst = binary.BigEndian.AppendUint64(dst, uint64(run.id))
			if !singletons {
				dst = binary.BigEndian.AppendUint32(dst, start)
				start += run.rows
			}
			return dst
		})
}

func assignedRunBounds(entries []byte, n, total int) (int, bool) {
	if n == 0 || total < n {
		return 0, false
	}
	singletons := n == total
	width := sidxAssignedEntryBytes
	if singletons {
		width = sidxAssignedIDBytes
	}
	var previous uint64
	var lastStart, maxRows int
	for i := range n {
		entry := entries[i*width:][:width]
		id := binary.BigEndian.Uint64(entry)
		if id <= previous {
			return 0, false
		}
		previous = id
		if singletons {
			continue
		}
		start := int(binary.BigEndian.Uint32(entry[sidxAssignedIDBytes:]))
		if start < 0 || start >= total || i == 0 && start != 0 || i > 0 && start <= lastStart {
			return 0, false
		}
		maxRows = max(maxRows, start-lastStart)
		lastStart = start
	}
	if singletons {
		return 1, true
	}
	return max(maxRows, total-lastStart), true
}

func searchAssignedSidx(entries []byte, n, width int, id signal.SeriesID) (int, bool) {
	if id.Hi != 0 {
		return 0, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		switch candidate := binary.BigEndian.Uint64(entries[mid*width:]); {
		case candidate < id.Lo:
			lo = mid + 1
		case candidate > id.Lo:
			hi = mid
		default:
			return mid, true
		}
	}
	return 0, false
}
