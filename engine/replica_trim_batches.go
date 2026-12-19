package engine

import (
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

const replicaTrimBatchSeries = 1024

type replicaTrimWork struct {
	id         signal.SeriesID
	buffer     *sampleBuf
	offset     int
	rowCount   int
	proofCount int
	shortRun   int // One-based index into the value snapshots, zero for dense buffers.
	keep       uint8
	supported  bool
}

type replicaShortRunSnapshot struct {
	ts     [maxColumnarHeadRun]int64
	values [maxColumnarHeadRun]uint64
}

type replicaTrimCapture struct {
	rows      []replicaSampleProof
	work      []replicaTrimWork
	shortRuns []replicaShortRunSnapshot
	skipped   bool
}

// trimReplicaBatchesLocked keeps the catalog pinned while exact proofs release the writer gate.
func (e *Engine) trimReplicaBatchesLocked(
	ctx context.Context, parts []*part, candidates []signal.SeriesID,
) (rebuild, complete bool, err error) {
	h, term := e.head, e.term()
	valid := func() bool {
		return e.head == h && e.term() == term && !e.hasDetachedSamples() && e.diskSeriesCompleteLocked()
	}
	view := h.series.View()
	// Exact trim removes only IDs already in durable parts. If cleanup also
	// removes a head-only descriptor without samples, recount the membership.
	rebuild = h.hasUnprovedEmptyIdentities()
	count, idAt := view.Len(), view.ID
	if candidates != nil {
		count, idAt = len(candidates), func(i int) signal.SeriesID { return candidates[i] }
	} else if n := h.sampleSeriesCount(); n <= maxReplicaTrimOrderIDs {
		ids := make([]signal.SeriesID, 0, n)
		for id := range h.sampleRuns {
			ids = append(ids, id)
		}
		if err := e.mu.WithWriters(func() error {
			slices.SortFunc(ids, signal.SeriesID.Compare)
			return ctx.Err()
		}); err != nil {
			return false, false, err
		}
		count, idAt = len(ids), func(i int) signal.SeriesID { return ids[i] }
	}
	defer func() {
		if e.head == h {
			rebuild = rebuild || h.hasUnprovedEmptyIdentities()
			e.finishDiskReplicaTrimLocked(h.bytes, rebuild || err != nil)
		}
	}()
	var readers replicaTrimReaders
	defer readers.close()
	capture := replicaTrimCapture{work: make([]replicaTrimWork, 0, min(count, replicaTrimBatchSeries))}
	if c := h.buffers.columns; c != nil && c.rows > 0 {
		capture.shortRuns = make([]replicaShortRunSnapshot, 0, min(int(c.rows), replicaTrimBatchSeries))
	}
	next := 0
	for next < count && valid() {
		var empty bool
		next, empty = capture.fill(h, next, count, idAt)
		rebuild = rebuild || empty
		if len(capture.work) == 0 {
			break
		}
		err := e.mu.WithWriters(func() error {
			return capture.prove(ctx, parts, &readers)
		})
		if valid() {
			capture.apply(h)
		}
		clear(capture.work)
		if err != nil {
			return rebuild || !valid(), false, err
		}
	}
	current := valid()
	return rebuild || !current, current && next == count && !capture.skipped && ctx.Err() == nil, nil
}

func (c *replicaTrimCapture) prove(ctx context.Context, parts []*part, readers *replicaTrimReaders) error {
	for i := range c.work {
		if err := ctx.Err(); err != nil {
			return err
		}
		item := &c.work[i]
		proofs := orderReplicaProofRows(c.rows[item.offset : item.offset+item.rowCount])
		item.proofCount = len(proofs)
		ok, err := proveReplicaTrim(ctx, parts, item.id, proofs, readers)
		if err != nil {
			return errors.Wrap(err, "prove replica sample coverage")
		}
		item.supported = ok
		c.skipped = c.skipped || !ok
		if ok && item.shortRun != 0 {
			item.keep = c.shortRuns[item.shortRun-1].kept(item.rowCount, proofs)
		}
	}
	return nil
}

func (c *replicaTrimCapture) fill(h *head, start, end int, idAt func(int) signal.SeriesID) (int, bool) {
	c.rows, c.work, c.shortRuns = c.rows[:0], c.work[:0], c.shortRuns[:0]
	var empty bool
	for i := start; i < end; i++ {
		id := idAt(i)
		run := h.sampleRun(id)
		if run.buffer == nil && run.column.page == nil {
			if ref, ok := h.series.Ref(id); ok && h.replicaRetired.has(ref) {
				continue
			}
			empty = true
			continue
		}
		n := run.rows()
		if n == 0 {
			empty = true
			continue
		}
		if n > maxReplicaTrimSamples {
			c.skipped = true
			continue
		}
		if len(c.rows)+n > maxReplicaTrimSamples || len(c.work) == replicaTrimBatchSeries {
			return i, empty
		}
		offset := len(c.rows)
		c.rows = slices.Grow(c.rows, n)[:offset+n]
		buf := run.view()
		copyReplicaProofRows(c.rows[offset:], &buf)
		item := replicaTrimWork{id: id, buffer: run.buffer, rowCount: n, offset: offset}
		if run.column.page != nil {
			var snapshot replicaShortRunSnapshot
			for j, row := range c.rows[offset:] {
				snapshot.ts[j], snapshot.values[j] = row.timestamp, row.value
			}
			c.shortRuns = append(c.shortRuns, snapshot)
			item.shortRun = len(c.shortRuns)
		}
		c.work = append(c.work, item)
	}
	return end, empty
}

func (c *replicaTrimCapture) apply(h *head) {
	for i := range c.work {
		item := &c.work[i]
		if !item.supported {
			continue
		}
		proofs := c.rows[item.offset : item.offset+item.proofCount]
		run := h.sampleRun(item.id)
		if run.rows() != item.rowCount {
			c.skipped = true
			continue
		}
		if item.shortRun != 0 {
			if run.column.page != nil {
				if !h.applyReplicaShortTrim(run.column, &c.shortRuns[item.shortRun-1], item.keep) {
					c.skipped = true
				}
			} else {
				c.skipped = true
			}
			continue
		}
		buf := run.buffer
		// Appends may extend a buffer or introduce conflicting values at a proved timestamp.
		if buf != item.buffer {
			c.skipped = true
			continue
		}
		trimProvenReplicaSamples(buf, proofs)
		removed := int64(item.rowCount-len(buf.ts)) * SampleBytes
		h.bytes -= removed
		h.replicaTrimmedBytes += removed
	}
	// Keep the old minimum as a safe lower bound until the final recount.
}

func (s *replicaShortRunSnapshot) kept(count int, proofs []replicaSampleProof) uint8 {
	var keep uint8
	at := 0
	for i, ts := range s.ts[:count] {
		if i > 0 && ts < s.ts[i-1] {
			at = searchReplicaProof(proofs, ts)
		} else {
			at = advanceReplicaProof(proofs, at, ts)
		}
		if at == len(proofs) || proofs[at].timestamp != ts || !proofs[at].seen || proofs[at].ambiguous {
			keep |= 1 << i
		}
	}
	return keep
}

func (h *head) applyReplicaShortTrim(column headColumnRun, snapshot *replicaShortRunSnapshot, keep uint8) bool {
	run := column.view()
	for i, ts := range run.ts {
		// Slot addresses and lengths can recur after reuse while the writer gate is released.
		if ts != snapshot.ts[i] || math.Float64bits(run.values[i]) != snapshot.values[i] {
			return false
		}
	}
	removed := h.buffers.columns.trim(column.slot, keep)
	h.bytes -= int64(removed) * SampleBytes
	return true
}
