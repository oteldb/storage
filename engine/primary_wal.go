package engine

import (
	"context"

	"github.com/oteldb/storage/wal"
)

// flushPrimaryWALLocked keeps wire batches self-contained. The disk batch can
// omit a descriptor recoverable in the same WAL epoch and checkpoint scope.
func (e *Engine) flushPrimaryWALLocked(ctx context.Context, batch *walBatch) error {
	return e.mu.WithReaders(func() error {
		if batch.lookupErr != nil {
			return batch.lookupErr
		}
		writer := e.cfg.WAL
		var scope wal.ReplayScope
		if writer != nil && !batch.empty() {
			var err error
			scope, err = writer.PrepareAppendScope()
			if err != nil {
				return err
			}
		}
		local, omitted, err := batch.encodePrimaryWire(e.head, scope)
		if err != nil || writer == nil || len(local) == 0 {
			return err
		}
		if err := writer.WriteFrames(local); err != nil {
			return err
		}
		batch.walScope = scope
		e.cfg.Obs.WAL.DescriptorsOmitted(ctx, omitted)
		return nil
	})
}

func (b *walBatch) resetFrameBuffers() {
	b.frames.Reset()
	b.descriptors = b.descriptors[:0]
	b.loggedReferences, b.loggedPackedBlocks = 0, 0
}

func (b *walBatch) encodePrimaryWire(h *head, scope wal.ReplayScope) ([]byte, int, error) {
	b.resetFrameBuffers()
	b.localFrames = b.localFrames[:0]
	view := b.encodingView(h, true)
	start, omitted := 0, 0
	for i, id := range b.order {
		a := &b.accs[i]
		before := b.frames.Len()
		if err := b.encodeSeriesIdentity(view, true, id, a); err != nil {
			return nil, 0, err
		}
		if scope != (wal.ReplayScope{}) && a.knownRef && h.slots.hasWALDescriptor(h.stateRefs[a.identityRef], scope) {
			b.localFrames = append(b.localFrames, b.frames.Bytes()[start:before]...)
			start = b.frames.Len()
			omitted++
		}
		if err := b.encodeSeriesSamples(id, a); err != nil {
			return nil, 0, err
		}
	}
	if start == 0 {
		return b.frames.Bytes(), 0, nil
	}
	b.localFrames = append(b.localFrames, b.frames.Bytes()[start:]...)
	return b.localFrames, omitted, nil
}
