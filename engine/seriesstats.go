package engine

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/signal"
)

// SeriesAgg is a per-series aggregate over a value window — enough to answer count, sum, min, max,
// and avg (Sum/Count) without the raw samples. It is the unit of the aggregate-pushdown fast path:
// a part precomputes one per series at write time (the stats sidecar) so a query whose range fully
// covers the part folds these instead of decoding its value column.
//
// Count and Sum are **weighted** by each sample's lossy-sampling factor (see
// [fetch.Batch.ScaleFactors]): a kept sample standing for N originals contributes N to Count and
// N·v to Sum, so a sampled tenant's count/sum/avg estimate the unsampled truth instead of the rows
// that survived. Min and Max are unweighted — an extremum does not depend on multiplicity. For an
// unsampled series every weight is 1 and Count equals Rows.
type SeriesAgg struct {
	Count float64
	// Rows is how many stored samples were folded, unweighted. It answers "how much data is
	// behind this" (an operator's question) where Count answers "how many events happened" (a
	// query's), and it is the aggregate's emptiness test: an integer, so it stays exact under the
	// add-then-subtract arithmetic a sliding window does to Count and Sum.
	Rows     int64
	Sum      float64
	Min, Max float64
}

// addSample folds one value carrying weight w into the aggregate. A weight is taken literally,
// including zero: the producers all default an absent weight to 1 (see [fetch.Batch.ScaleFactor]),
// so a zero here is real data, not a missing factor.
func (a *SeriesAgg) addSample(v, w float64) {
	if a.Rows == 0 {
		a.Min, a.Max = v, v
	} else {
		if v < a.Min {
			a.Min = v
		}
		if v > a.Max {
			a.Max = v
		}
	}

	a.Sum += w * v
	a.Count += w
	a.Rows++
}

// merge folds another aggregate in (the two must cover disjoint samples, or counts/sums double).
func (a *SeriesAgg) merge(b SeriesAgg) {
	if b.Rows == 0 {
		return
	}

	if a.Rows == 0 {
		*a = b

		return
	}

	a.Sum += b.Sum
	a.Count += b.Count
	a.Rows += b.Rows

	if b.Min < a.Min {
		a.Min = b.Min
	}

	if b.Max > a.Max {
		a.Max = b.Max
	}
}

// computeSeriesStats folds the (series, ts)-sorted flush columns into one [SeriesAgg] per series, in
// the order series first appear — which, given the sort, is each series' contiguous run. The values
// are the raw (unweighted) column, so the sidecar is written only for an unsampled part (no sf
// column); a sampled part falls back to the weighted decode path.
func computeSeriesStats(cols *flushColumns) ([]chunk.U128, []SeriesAgg) {
	var (
		ids   []chunk.U128
		stats []SeriesAgg
	)

	for i := range cols.series {
		if i == 0 || cols.series[i] != cols.series[i-1] {
			ids = append(ids, cols.series[i])
			stats = append(stats, SeriesAgg{})
		}

		if i+1 < len(cols.series) && cols.series[i] == cols.series[i+1] && cols.ts[i] == cols.ts[i+1] {
			continue
		}
		stats[len(stats)-1].addSample(cols.value[i], 1)
	}

	return ids, stats
}

const (
	statsMagicLegacy uint32 = 0x4F545341 // OTSA.
	statsMagic       uint32 = 0x4F545332 // OTS2, deduplicated statistics.
)

var statsCRC = crc32.MakeTable(crc32.Castagnoli)

// errStatsCorrupt marks an unreadable/absent stats sidecar; the caller falls back to decoding.
var (
	errStatsCorrupt    = errors.New("engine: corrupt series-stats sidecar")
	errStatsUnverified = errors.New("engine: legacy statistics may include duplicate timestamps")
)

// encodeSeriesStats serializes the per-series aggregates: [magic][uvarint n] then per series
// [u128 id][varint count][f64 sum][f64 min][f64 max], with a trailing CRC32C.
//
// The count stays an integer varint, and Rows is not written, because the sidecar is only ever
// produced for an **unsampled** part (both writers gate on the absence of a weight column): every
// weight is 1 there, so Count is integral and equals Rows. A sampled part has no sidecar and takes
// the weighted decode path, which is why weighting the aggregate needs no format change here.
func encodeSeriesStats(ids []chunk.U128, stats []SeriesAgg) []byte {
	return encodeSeriesStatsEntries(len(ids), func(i int) chunk.U128 { return ids[i] }, stats)
}

func encodeSeriesStatsEntries(count int, idAt func(int) chunk.U128, stats []SeriesAgg) []byte {
	const entryBytes = 16 + binary.MaxVarintLen64 + 3*8
	buf := make([]byte, 0, 8+binary.MaxVarintLen64+count*entryBytes)
	buf = binary.BigEndian.AppendUint32(buf, statsMagic)
	buf = binary.AppendUvarint(buf, uint64(count))

	for i := range count {
		id := idAt(i)
		buf = binary.BigEndian.AppendUint64(buf, id.Hi)
		buf = binary.BigEndian.AppendUint64(buf, id.Lo)
		buf = binary.AppendVarint(buf, int64(stats[i].Count))
		buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(stats[i].Sum))
		buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(stats[i].Min))
		buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(stats[i].Max))
	}

	return binary.BigEndian.AppendUint32(buf, crc32.Checksum(buf, statsCRC))
}

// decodeSeriesStats parses a stats sidecar into a per-series map. It bounds-checks every field and
// never panics, returning [errStatsCorrupt] on any malformed input so a reader can fall back to
// decoding the value column.
func decodeSeriesStats(data []byte) (map[signal.SeriesID]SeriesAgg, error) {
	return decodeSelectedSeriesStats(data, nil)
}

func decodeSelectedSeriesStats(data []byte, selected []signal.SeriesID) (map[signal.SeriesID]SeriesAgg, error) {
	if len(data) < 8 {
		return nil, errStatsCorrupt
	}

	body := data[:len(data)-4]
	if crc32.Checksum(body, statsCRC) != binary.BigEndian.Uint32(data[len(data)-4:]) {
		return nil, errors.Wrap(errStatsCorrupt, "crc")
	}

	switch binary.BigEndian.Uint32(body) {
	case statsMagic:
	case statsMagicLegacy:
		return nil, errStatsUnverified
	default:
		return nil, errors.Wrap(errStatsCorrupt, "magic")
	}

	rest := body[4:]
	n, m := binary.Uvarint(rest)
	if m <= 0 {
		return nil, errors.Wrap(errStatsCorrupt, "count")
	}
	rest = rest[m:]

	if n > uint64(len(rest)/41) {
		return nil, errStatsCorrupt
	}
	capacity := int(n)
	if selected != nil {
		capacity = min(capacity, len(selected))
	}
	out := make(map[signal.SeriesID]SeriesAgg, capacity)
	for range n {
		if len(rest) < 16 {
			return nil, errors.Wrap(errStatsCorrupt, "id")
		}
		id := signal.SeriesID{Hi: binary.BigEndian.Uint64(rest[:8]), Lo: binary.BigEndian.Uint64(rest[8:16])}
		rest = rest[16:]

		if selected != nil {
			if _, found := slices.BinarySearchFunc(selected, id, signal.SeriesID.Compare); !found {
				rest = skipSeriesStat(rest)
				if rest == nil {
					return nil, errStatsCorrupt
				}
				continue
			}
		}
		var stat SeriesAgg
		var err error
		rest, stat, err = nextSeriesStat(rest)
		if err != nil {
			return nil, err
		}
		out[id] = stat
	}

	return out, nil
}

func skipSeriesStat(body []byte) []byte {
	_, used := binary.Varint(body)
	if used <= 0 || len(body)-used < 24 {
		return nil
	}
	return body[used+24:]
}

func nextSeriesStat(body []byte) ([]byte, SeriesAgg, error) {
	rows, used := binary.Varint(body)
	if used <= 0 || len(body)-used < 24 {
		return nil, SeriesAgg{}, errStatsCorrupt
	}
	body = body[used:]
	return body[24:], SeriesAgg{
		Count: float64(rows), Rows: rows,
		Sum: math.Float64frombits(binary.BigEndian.Uint64(body)),
		Min: math.Float64frombits(binary.BigEndian.Uint64(body[8:])),
		Max: math.Float64frombits(binary.BigEndian.Uint64(body[16:])),
	}, nil
}
