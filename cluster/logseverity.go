package cluster

import (
	"context"
	"net/http"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/attribute"

	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

// LogSeverityPath serves exact severity presence for a log shard and time window.
const LogSeverityPath = "/internal/logs/severity-present"

// ErrLogSeverityUnsupported means a peer predates the severity-presence RPC.
var ErrLogSeverityUnsupported = errors.New("cluster: log severity presence unsupported")

// LogSeverityHandler serves [LogSeverityPath].
func LogSeverityHandler(fn func(context.Context, string, int64, int64) (bool, error), opts ...Option) http.Handler {
	o := resolveOpts(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r, err := decodeEnumRequest(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.sig != signal.Log || len(r.matchers) != 0 {
			http.Error(w, "severity presence requires an unfiltered log window", http.StatusBadRequest)
			return
		}

		ctx, span := o.Tracer.Start(obs.ExtractHTTP(req.Context(), req.Header), "cluster.serve.log_severity")
		defer func() { endSpan(span, err) }()
		var present bool
		present, err = fn(ctx, r.tenant, r.start, r.end)
		if err != nil {
			writeRPCError(w, err)
			return
		}
		span.SetAttributes(attribute.Bool("storage.severity_present", present))
		var result byte
		if present {
			result = 1
		}
		_, _ = w.Write([]byte{result})
	})
}

// FetchLogSeverity checks a peer's log shard for any severity in the window.
func FetchLogSeverity(
	ctx context.Context, client *http.Client, addr, tenant string, start, end int64, opts ...Option,
) (_ bool, err error) {
	ctx, span := enumClientSpan(ctx, resolveOpts(opts), "cluster.log_severity", addr, signal.Log)
	defer func() { endSpan(span, err) }()

	body, err := postEnum(ctx, client, addr, LogSeverityPath, EncodeFetchRequest(signal.Log, tenant, start, end, nil))
	if err != nil {
		return false, err
	}
	if len(body) != 1 || body[0] > 1 {
		return false, errors.New("cluster: malformed log severity response")
	}
	return body[0] == 1, nil
}
