package engine

import (
	"context"
	"maps"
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
func (e *Engine) trimReplicaBatchesLocked(ctx context.Context, parts []*part) error {
	h, term := e.head, e.term()
	valid := func() bool {
		return e.head == h && e.term() == term && e.flushing == nil && e.diskSeriesCompleteLocked()
	}
	view := h.series.View()
	count, idAt := view.Len(), view.ID
	if len(h.samples) <= maxReplicaTrimOrderIDs {
		ids := slices.AppendSeq(make([]signal.SeriesID, 0, len(h.samples)), maps.Keys(h.samples))
		if err := e.mu.WithWriters(func() error {
			slices.SortFunc(ids, signal.SeriesID.Compare)
			return ctx.Err()
		}); err != nil {
			return err
		}
		count, idAt = len(ids), func(i int) signal.SeriesID { return ids[i] }
	}
	defer func() {
		if e.head == h {
			e.finishDiskReplicaTrimLocked(h.bytes)
		}
	}()
	var readers replicaTrimReaders
	defer readers.close()
	var rows []replicaSampleProof
	work := make([]replicaTrimWork, 0, min(count, replicaTrimBatchSeries))
	for next := 0; next < count && valid(); {
		rows, work, next = captureReplicaTrimBatch(h, rows[:0], work[:0], next, count, idAt)
		if len(work) == 0 {
			break
		}
		err := e.mu.WithWriters(func() error {
			for i := range work {
				if err := ctx.Err(); err != nil {
					return err
				}
				item := &work[i]
				proofs := orderReplicaProofRows(rows[item.offset : item.offset+item.rowCount])
				item.proofCount = len(proofs)
				ok, err := proveReplicaTrim(ctx, parts, item.id, proofs, &readers)
				if err != nil {
					return errors.Wrap(err, "prove replica sample coverage")
				}
				item.supported = ok
			}
			return nil
		})
		if valid() {
			h.applyReplicaTrimBatch(rows, work)
		}
		clear(work)
		if err != nil {
			return err
		}
	}
	return nil
}

func captureReplicaTrimBatch(h *head, rows []replicaSampleProof, work []replicaTrimWork, start, end int,
	idAt func(int) signal.SeriesID,
) ([]replicaSampleProof, []replicaTrimWork, int) {
	for i := start; i < end; i++ {
		id := idAt(i)
		buf := h.samples[id]
		if buf == nil || len(buf.ts) == 0 || len(buf.ts) > maxReplicaTrimSamples {
			continue
		}
		if len(rows)+len(buf.ts) > maxReplicaTrimSamples || len(work) == replicaTrimBatchSeries {
			return rows, work, i
		}
		offset := len(rows)
		rows = slices.Grow(rows, len(buf.ts))[:offset+len(buf.ts)]
		copyReplicaProofRows(rows[offset:], buf)
		work = append(work, replicaTrimWork{id: id, buffer: buf, rowCount: len(buf.ts), offset: offset})
	}
	return rows, work, end
}

func (h *head) applyReplicaTrimBatch(rows []replicaSampleProof, work []replicaTrimWork) {
	for i := range work {
		item := &work[i]
		buf := h.samples[item.id]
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
