package mergeplan

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/buildbudget"
)

// Workspace prices the peak memory of one immutable-part merge.
type Workspace struct {
	Resident      int64
	Open          int64
	Output        int64
	HalfForOutput bool
}

// Bytes returns the required reservation. Opening and output can use the same scratch.
func (w Workspace) Bytes() int64 {
	required := buildbudget.Add(w.Resident, max(w.Open, w.Output))
	if w.HalfForOutput {
		required = max(required, buildbudget.Mul(w.Resident, 2))
	}
	return required
}

// Admission reserves bytes in a shared memory pool and returns their release function.
type Admission func(context.Context, int64, bool) (func(), bool, error)

// Reserve claims the planned bytes. Background callers pass wait=false to defer when the pool is busy.
func Reserve(ctx context.Context, admit Admission, bytes int64, wait bool) (func(), bool, error) {
	if admit == nil {
		return func() {}, true, nil
	}
	release, ok, err := admit(ctx, bytes, wait)
	if err != nil {
		return nil, false, err
	}
	if !ok && wait {
		return nil, false, errors.New("merge admission declined a merge that asked to wait")
	}
	return release, ok, nil
}
