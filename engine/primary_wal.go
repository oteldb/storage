package engine

import "context"

// flushPrimaryWALLocked keeps wire batches self-contained. The disk batch can
// omit a descriptor already recoverable in the very same WAL segment.
func (e *Engine) flushPrimaryWALLocked(ctx context.Context, batch *walBatch) error {
	return e.mu.WithReaders(func() error {
		if batch.lookupErr != nil {
			return batch.lookupErr
		}
		if e.cfg.AssignedMetricIDs {
			return e.flushAssignedPrimaryWAL(batch)
		}
		writer := e.cfg.WAL
		segment := 0
		if writer != nil {
			segment = writer.CurrentAppendSegment()
		}
		local, omitted, err := batch.encodePrimaryWire(e.head, segment)
		if err != nil || writer == nil || len(local) == 0 {
			return err
		}
		if err := writer.WriteFrames(local); err != nil {
			return err
		}
		batch.walSegment = writer.Seq()
		e.cfg.Obs.WAL.DescriptorsOmitted(ctx, omitted)
		return nil
	})
}

func (b *walBatch) resetFrameBuffers() {
	b.frames.Reset()
	b.descriptors = b.descriptors[:0]
	b.loggedReferences, b.loggedPackedBlocks = 0, 0
}

func (b *walBatch) encodePrimaryWire(h *head, segment int) ([]byte, int, error) {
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
		if segment != 0 && a.knownRef && h.slots.hasWALDescriptor(h.stateRefs[a.identityRef], segment) {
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

func (e *Engine) flushAssignedPrimaryWAL(batch *walBatch) error {
	if err := e.encodeAssignedBatch(batch, true); err != nil {
		return err
	}
	if e.cfg.WAL == nil || batch.frames.Len() == 0 {
		return nil
	}
	return e.cfg.WAL.WriteFrames(batch.frames.Bytes())
}
