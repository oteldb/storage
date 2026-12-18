package engine

import (
	"context"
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
	supported  bool
}

// trimReplicaBatchesLocked keeps the catalog pinned while exact proofs release the writer gate.
func (e *Engine) trimReplicaBatchesLocked(ctx context.Context, parts []*part) (rebuild bool, err error) {
	h, term := e.head, e.term()
	valid := func() bool {
		return e.head == h && e.term() == term && !e.hasDetachedSamples() && e.diskSeriesCompleteLocked()
	}
	view := h.series.View()
	// Exact trim removes only IDs already in durable parts. If cleanup also
	// removes a head-only descriptor without samples, recount the membership.
	rebuild = h.hasUnprovedEmptyIdentities()
	count, idAt := view.Len(), view.ID
	if n := h.sampleSeriesCount(); n <= maxReplicaTrimOrderIDs {
		ids := make([]signal.SeriesID, 0, n)
		for id := range h.sampleEntries() {
			ids = append(ids, id)
		}
		if err := e.mu.WithWriters(func() error {
			slices.SortFunc(ids, signal.SeriesID.Compare)
			return ctx.Err()
		}); err != nil {
			return false, err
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
	var rows []replicaSampleProof
	work := make([]replicaTrimWork, 0, min(count, replicaTrimBatchSeries))
	for next := 0; next < count && valid(); {
		var empty bool
		rows, work, next, empty = captureReplicaTrimBatch(h, rows[:0], work[:0], next, count, idAt)
		rebuild = rebuild || empty
		if len(work) == 0 {
			break
		}
		err := e.mu.WithWriters(func() error {
			return proveReplicaTrimBatch(ctx, parts, rows, work, &readers)
		})
		if valid() {
			h.applyReplicaTrimBatch(rows, work)
		}
		clear(work)
		if err != nil {
			return rebuild || !valid(), err
		}
	}
	return rebuild || !valid(), nil
}

func proveReplicaTrimBatch(
	ctx context.Context,
	parts []*part,
	rows []replicaSampleProof,
	work []replicaTrimWork,
	readers *replicaTrimReaders,
) error {
	for i := range work {
		if err := ctx.Err(); err != nil {
			return err
		}
		item := &work[i]
		proofs := orderReplicaProofRows(rows[item.offset : item.offset+item.rowCount])
		item.proofCount = len(proofs)
		ok, err := proveReplicaTrim(ctx, parts, item.id, proofs, readers)
		if err != nil {
			return errors.Wrap(err, "prove replica sample coverage")
		}
		item.supported = ok
	}
	return nil
}

func captureReplicaTrimBatch(h *head, rows []replicaSampleProof, work []replicaTrimWork, start, end int,
	idAt func(int) signal.SeriesID,
) ([]replicaSampleProof, []replicaTrimWork, int, bool) {
	var empty bool
	for i := start; i < end; i++ {
		id := idAt(i)
		buf := h.sampleBuffer(id)
		if buf == nil {
			if ref, ok := h.series.Ref(id); ok && h.replicaRetired.has(ref) {
				continue
			}
			empty = true
			continue
		}
		if len(buf.ts) == 0 {
			empty = true
			continue
		}
		if len(buf.ts) > maxReplicaTrimSamples {
			continue
		}
		if len(rows)+len(buf.ts) > maxReplicaTrimSamples || len(work) == replicaTrimBatchSeries {
			return rows, work, i, empty
		}
		offset := len(rows)
		rows = slices.Grow(rows, len(buf.ts))[:offset+len(buf.ts)]
		copyReplicaProofRows(rows[offset:], buf)
		work = append(work, replicaTrimWork{id: id, buffer: buf, rowCount: len(buf.ts), offset: offset})
	}
	return rows, work, end, empty
}

func (h *head) applyReplicaTrimBatch(rows []replicaSampleProof, work []replicaTrimWork) {
	for i := range work {
		item := &work[i]
		buf := h.sampleBuffer(item.id)
		// Appends may extend a buffer or introduce conflicting values at a proved timestamp.
		if !item.supported || buf != item.buffer || len(buf.ts) != item.rowCount {
			continue
		}
		trimProvenReplicaSamples(buf, rows[item.offset:item.offset+item.proofCount])
		removed := int64(item.rowCount-len(buf.ts)) * SampleBytes
		h.bytes -= removed
		h.replicaTrimmedBytes += removed
	}
	// Keep the old minimum as a safe lower bound until the final recount.
}
