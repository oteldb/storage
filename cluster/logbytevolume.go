package cluster

import (
	"bytes"
	"context"
	"net/http"
	"net/url"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
)

// LogByteVolumePath serves per-stream log body length totals for evaluation windows.
const LogByteVolumePath = "/internal/logs/byte-volume"

// LogByteVolumeHandler serves the byte-volume aggregate under the caller's read allowance.
func LogByteVolumeHandler(fn AggregateWindowFunc, opts ...Option) http.Handler {
	h := aggregateWindowHandler(fn, "cluster.serve.log_byte_volume", opts...)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		h.ServeHTTP(w, req.WithContext(recvBudget(req.Context(), req.Header)))
	})
}

// LogByteVolume requests per-stream byte totals from the peer.
func (a *RemoteAggregator) LogByteVolume(
	ctx context.Context, tenant string, start, end int64, spec engine.WindowSpec, eq []fetch.EqualMatcher,
) (_ []engine.NamedWindowAgg, err error) {
	ctx, span := a.clientSpan(ctx, "cluster.log_byte_volume")
	defer func() { endSpan(span, err) }()

	payload := appendStringMatchers(EncodeAggregateWindowRequest(tenant, start, end, spec, eq), a.stringMatchers)
	u := (&url.URL{Scheme: httpScheme, Host: a.addr}).JoinPath(LogByteVolumePath)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, errors.Wrap(err, "build log byte volume request")
	}
	obs.InjectHTTP(ctx, req.Header)
	sendBudget(ctx, req.Header)

	resp, err := a.client.Do(req)
	if err != nil {
		return nil, errors.Wrap(err, "request log byte volume")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fetch.ErrLogByteVolumeUnsupported
	}
	body, release, err := readBudgetedBody(ctx, resp.Body, resp.ContentLength, false)
	if err != nil {
		return nil, err
	}
	defer release()
	if resp.StatusCode != http.StatusOK {
		return nil, statusError(a.addr, LogByteVolumePath, resp.StatusCode, body)
	}
	return DecodeWindowAggregates(body)
}
