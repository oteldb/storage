package retry_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"syscall"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"

	"github.com/oteldb/storage/internal/retry"
)

var (
	errInner = errors.New("inner")
	errOther = errors.New("some other transport error")
)

func TestTransient(t *testing.T) {
	t.Parallel()

	assert.False(t, retry.Transient(nil))
	assert.False(t, retry.Transient(context.Canceled), "parent gave up")
	assert.True(t, retry.Transient(context.DeadlineExceeded), "per-try deadline is retryable")
	assert.True(t, retry.Transient(io.ErrUnexpectedEOF))
	assert.True(t, retry.Transient(syscall.ECONNRESET))
	assert.True(t, retry.Transient(&net.OpError{Op: "read", Err: errInner}))
	assert.False(t, retry.Transient(errOther))
	assert.True(t, retry.TransientOrUnknown(errOther))
	assert.False(t, retry.TransientOrUnknown(nil))
	assert.False(t, retry.TransientOrUnknown(errors.Wrap(context.Canceled, "request")))
}

type statusError int

func (e statusError) Error() string       { return http.StatusText(int(e)) }
func (e statusError) HTTPStatusCode() int { return int(e) }

func TestTransientHTTPStatus(t *testing.T) {
	t.Parallel()

	assert.True(t, retry.Transient(errors.Join(statusError(http.StatusPartialContent), io.ErrUnexpectedEOF)))
	refused := &net.OpError{Op: "read", Err: statusError(http.StatusForbidden)}
	assert.False(t, retry.Transient(refused))
	assert.False(t, retry.TransientOrUnknown(refused))
	assert.True(t, retry.Transient(errors.Wrap(statusError(http.StatusTooManyRequests), "read")))
	assert.False(t, retry.Transient(statusError(0)))
	assert.True(t, retry.TransientOrUnknown(statusError(0)))
	assert.True(t, retry.Transient(&net.OpError{Op: "read", Err: statusError(0)}))
}

func TestConnFailure(t *testing.T) {
	t.Parallel()

	assert.False(t, retry.ConnFailure(nil))
	assert.True(t, retry.ConnFailure(syscall.ECONNREFUSED))
	assert.True(t, retry.ConnFailure(&net.OpError{Op: "dial", Err: errInner}))
	assert.False(t, retry.ConnFailure(&net.OpError{Op: "read", Err: errInner}), "ambiguous: request may have been applied")
	assert.False(t, retry.ConnFailure(context.DeadlineExceeded), "ambiguous timeout is not safe to retry for writes")
}

func TestRetryableStatus(t *testing.T) {
	t.Parallel()

	assert.True(t, retry.RetryableStatus(500))
	assert.True(t, retry.RetryableStatus(503))
	assert.True(t, retry.RetryableStatus(429))
	assert.False(t, retry.RetryableStatus(404))
	assert.False(t, retry.RetryableStatus(400))
	assert.False(t, retry.RetryableStatus(200))
}
