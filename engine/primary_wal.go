package engine

import (
	"context"

	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

// flushPrimaryWALLocked keeps wire batches self-contained. The disk batch can
// omit a descriptor already recoverable in the very same WAL segment.
func (e *Engine) flushPrimaryWALLocked(ctx context.Context, batch *walBatch, wire bool) error {
	return e.mu.WithReaders(func() error {
		if batch.lookupErr != nil {
			return batch.lookupErr
		}
		if e.uses64BitMetricIDs() {
			return e.flushAssignedPrimaryWAL(ctx, batch, wire)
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
	b.assignedWAL = obs.AssignedWALWrite{}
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
		if segment != 0 && a.knownRef && h.slots.hasWALDescriptor(h.stateRefs[a.identityRef], uint64(segment)) {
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

func (e *Engine) flushAssignedPrimaryWAL(ctx context.Context, b *walBatch, wire bool) error {
	writer := e.cfg.WAL
	reuse := writer != nil && e.assignedWALReuse()
	var scope uint64
	if reuse {
		scope = writer.RegistrationScope()
	}
	b.resetFrameBuffers()
	b.localFrames = b.localFrames[:0]
	view := b.encodingView(e.head, true)
	start, omitted := 0, 0
	for i, key := range b.order {
		a := &b.accs[i]
		if a.encodedHead {
			b.stageHeadDescriptor(a)
		}
		id := signal.MetricSeriesID(key.Lo)
		known := reuse && e.assignedRegistrationRecoverable(a, scope)
		before := b.frames.Len()
		if wire || !known {
			if err := b.writeAssignedRegistration(view, id, a); err != nil {
				return err
			}
			if writer != nil && !known {
				a.assignedRegistered = true
				b.fw.AccountMetricRegistration(&b.assignedWAL)
			}
		}
		if known {
			omitted++
			if wire {
				b.localFrames = append(b.localFrames, b.frames.Bytes()[start:before]...)
				start = b.frames.Len()
			}
		}
		if err := b.writeAssignedSamples(id, a); err != nil {
			return err
		}
		if writer != nil {
			b.fw.AccountMetricSamples(&b.assignedWAL, len(a.ts), a.sampled)
		}
	}
	if writer == nil || b.frames.Len() == 0 {
		return nil
	}
	local := b.frames.Bytes()
	if start != 0 {
		b.localFrames = append(b.localFrames, local[start:]...)
		local = b.localFrames
	}
	if err := writer.WriteFrames(local); err != nil {
		return err
	}
	if reuse {
		b.walRegistrationScope = writer.RegistrationScope()
	}
	e.cfg.Obs.WAL.AssignedWrite(ctx, b.assignedWAL)
	e.cfg.Obs.WAL.DescriptorsOmitted(ctx, omitted)
	return nil
}
