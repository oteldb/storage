package seriesindex

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

const metricRadixBits = 12

type metricFence struct {
	id                 uint64
	offset             int64
	packed, raw, count uint32
	page               uint32
}

type metricRadixDirectory struct {
	fences   []metricFence
	dispatch [1<<metricRadixBits + 1]uint32
	before   uint32
}

// RadixBytes bounds the optional retained page directory for this immutable run.
func (d *MetricDictionary) RadixBytes() int64 {
	return memsize.Of[metricRadixDirectory]() + int64(d.table.pages)*memsize.Of[metricFence]()
}

// PrepareRadix validates and retains a directory within the caller's reserved RadixBytes.
// Call before making the dictionary available to readers. False leaves ordinary seeks available.
func (d *MetricDictionary) PrepareRadix(ctx context.Context) (bool, error) {
	if d.radix != nil {
		return true, nil
	}
	t := d.table
	if t.pages == 0 || !backend.RangesNatively(ctx, t.b, t.key) {
		return false, nil
	}
	// The existing format groups first keys immediately before the directory.
	// Keep both temporary reads bounded by the size of the retained directory.
	dirBytes := int64(t.pages) * directorySize
	budget := readbudget.From(ctx)
	if err := budget.Reserve(dirBytes); err != nil {
		return false, nil
	}
	defer budget.Release(dirBytes)
	directory, err := backend.ReadAt(ctx, t.b, t.key, t.dir, dirBytes)
	if err != nil {
		return false, err
	}
	if int64(len(directory)) != dirBytes {
		return false, errors.Wrap(ErrCorrupt, "short page directory")
	}
	first, err := t.parseDirectoryEntry(directory[:directorySize])
	if err != nil {
		return false, err
	}
	keyBytes := t.dir - int64(first.keyOff)
	if keyBytes > d.RadixBytes() {
		return false, nil
	}
	if err := budget.Reserve(keyBytes); err != nil {
		return false, nil
	}
	defer budget.Release(keyBytes)
	keys, err := backend.ReadAt(ctx, t.b, t.key, int64(first.keyOff), keyBytes)
	if err != nil {
		return false, err
	}
	if int64(len(keys)) != keyBytes {
		return false, errors.Wrap(ErrCorrupt, "short directory key block")
	}
	dir := &metricRadixDirectory{fences: make([]metricFence, 0, t.pages)}
	ok, err := t.fillMetricRadix(ctx, dir, directory, keys, first.keyOff)
	if err != nil || !ok {
		return false, err
	}
	d.radix = dir
	return true, nil
}

func (t *Table) fillMetricRadix(ctx context.Context, dir *metricRadixDirectory, directory, keys []byte, firstKey uint64) (bool, error) {
	var previous []byte
	for page := range t.pages {
		if page%256 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		off := int(page) * directorySize
		entry, err := t.parseDirectoryEntry(directory[off : off+directorySize])
		if err != nil {
			return false, err
		}
		if entry.keyOff < firstKey {
			return false, nil // The bulk key range cannot serve this layout.
		}
		keyStart := entry.keyOff - firstKey
		key := keys[keyStart : keyStart+uint64(entry.keyLen)]
		if !entry.validKey(key) || page > 0 && bytes.Compare(previous, key) >= 0 {
			return false, errors.Wrap(ErrCorrupt, "directory key or order")
		}
		previous = key
		if len(key) != 0 && key[0] == 'i' {
			if len(key) != 9 {
				return false, nil
			}
			dir.fences = append(dir.fences, metricFence{
				id: binary.BigEndian.Uint64(key[1:]), page: page, offset: entry.offset,
				packed: entry.packed, raw: entry.raw, count: entry.count,
			})
		} else if bytes.Compare(key, []byte{'i'}) < 0 {
			dir.before = page
		}
	}
	if len(dir.fences) == 0 {
		return false, nil
	}
	dir.buildDispatch()
	return true, nil
}

// ReleaseRadix drops the directory after the run's readers have retired.
func (d *MetricDictionary) ReleaseRadix() { d.radix = nil }

func (d *metricRadixDirectory) buildDispatch() {
	var next int
	for prefix := range d.dispatch {
		for next < len(d.fences) && d.fences[next].id>>(64-metricRadixBits) < uint64(prefix) {
			next++
		}
		d.dispatch[prefix] = uint32(next)
	}
}

func (d *metricRadixDirectory) predecessor(id uint64) int {
	prefix := id >> (64 - metricRadixBits)
	// Include the predecessor from the prior prefix, even when this prefix is empty.
	lo, hi := max(int(d.dispatch[prefix])-1, 0), int(d.dispatch[prefix+1])
	for lo < hi {
		mid := lo + (hi-lo)/2
		if d.fences[mid].id <= id {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func (c *Cursor) seekMetricPage(key []byte) bool {
	if err := c.ctx.Err(); err != nil {
		c.err = err
		return false
	}
	d := c.metricRadix
	i := d.predecessor(binary.BigEndian.Uint64(key[1:]))
	if i < 0 {
		if (c.page != int64(d.before) || bytes.Compare(c.key, key) > 0) && !c.load(d.before, true) {
			return false
		}
	} else {
		f := d.fences[i]
		var first [9]byte
		p := pageInfo{
			first:  appendMetricDictionaryKey(first[:0], 'i', signal.MetricSeriesID(f.id)),
			offset: f.offset, packed: f.packed, raw: f.raw, count: f.count,
		}
		if (c.page != int64(f.page) || bytes.Compare(c.key, key) > 0) && !c.loadPage(f.page, p, true) {
			return false
		}
	}
	return c.seekForward(key)
}
