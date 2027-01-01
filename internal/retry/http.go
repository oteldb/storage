package retry

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"syscall"
)

// Transient reports whether an idempotent call failed with a retryable
// HTTP status or a known transport error.
func Transient(err error) bool {
	return transient(err, false)
}

// TransientOrUnknown also retries unclassified errors from idempotent
// operations whose implementations may return opaque transport errors.
func TransientOrUnknown(err error) bool {
	return transient(err, true)
}

type httpStatusError interface {
	error
	HTTPStatusCode() int
}

func transient(err error, retryUnknown bool) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}

	if response, ok := errors.AsType[httpStatusError](err); ok {
		// A body read may fail after a successful response. Some SDK errors have no response (code zero).
		if code := response.HTTPStatusCode(); code >= http.StatusMultipleChoices {
			return RetryableStatus(code)
		}
	}

	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) {
		return true
	}

	_, ok := errors.AsType[net.Error](err)
	return ok || retryUnknown
}

// ConnFailure reports whether err means the request never reached the server — a dial failure or a
// refused connection. It is the *safe* retry predicate for non-idempotent calls (writes): retrying
// is correct only when we know the server did not act on the request. An ambiguous failure (a
// timeout after the body was sent) returns false, giving writes at-most-once semantics.
func ConnFailure(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}

	var oe *net.OpError
	if errors.As(err, &oe) && oe.Op == "dial" {
		return true
	}

	return false
}

// RetryableStatus reports whether an HTTP status code is a transient server-side failure (5xx, or
// 429 Too Many Requests). 4xx (except 429) is a permanent client error and must not be retried.
func RetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code >= 500
}
