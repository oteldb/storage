package mergeplan

import (
	"context"
	"slices"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/diskguard"
)

// Batch tracks available inputs and aggregate disk reservations within a pinned snapshot.
// The caller serializes planning and owns input lifetimes and memory grants.
type Batch[P comparable] struct {
	remaining []P
	size      diskguard.Reserve
}

// NewBatch claims the first already-admitted job.
func NewBatch[P comparable](parts, first []P, size diskguard.Reserve) Batch[P] {
	b := Batch[P]{remaining: slices.Clone(parts), size: size}
	b.remove(first)
	return b
}

// Remaining returns the unclaimed inputs. Callers must treat the slice as read-only.
func (b *Batch[P]) Remaining() []P { return b.remaining }

// Claim reserves disk for the entire batch before removing the new job's inputs.
func (b *Batch[P]) Claim(ctx context.Context, be backend.Backend, guard *diskguard.Guard, parts []P, size diskguard.Reserve) error {
	total := diskguard.Reserve{
		Bytes:  buildbudget.Add(b.size.Bytes, size.Bytes),
		Inodes: buildbudget.Add(b.size.Inodes, size.Inodes),
	}
	if err := guard.Admit(ctx, be, total.Bytes, total.Inodes); err != nil {
		return err
	}
	b.size = total
	b.remove(parts)
	return nil
}

func (b *Batch[P]) remove(parts []P) {
	b.remaining = slices.DeleteFunc(b.remaining, func(p P) bool { return slices.Contains(parts, p) })
}

// Run builds all admitted jobs and visits every result in plan order. On any failure,
// visit still runs for every job so the caller can release grants and dispose outputs.
func Run[J any](jobs []J, build, visit func(*J)) {
	switch len(jobs) {
	case 0:
		return
	case 1:
		build(&jobs[0])
		visit(&jobs[0])
	default:
		done := make([]chan struct{}, len(jobs))
		for i := range jobs {
			done[i] = make(chan struct{})
			go func() {
				defer close(done[i])
				build(&jobs[i])
			}()
		}
		for i := range jobs {
			<-done[i]
			visit(&jobs[i])
		}
	}
}
