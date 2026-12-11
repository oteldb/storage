package cluster

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/http"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

const (
	fetchStreamHeader  = "X-Oteldb-Fetch-Stream"
	fetchStreamVersion = "1"
	streamTargetBytes  = 256 << 10
	streamMaxBatches   = 256
	streamLogRows      = 1024
	streamErrorBytes   = 4 << 10
)

const (
	streamRaw byte = iota + 1
	streamZSTD
	streamEnd
	streamError
	streamBudgetError
)

func supportsStream(sig signal.Signal) bool {
	return sig == signal.Metric || sig == signal.Log
}

func streamFetchResponse(
	ctx context.Context,
	w http.ResponseWriter,
	req *http.Request,
	r fetch.Request,
	open IteratorFetchFunc,
	encode func([]byte, []*fetch.Batch) ([]byte, error),
) error {
	it, err := open(ctx, r)
	if err != nil {
		writeRPCError(w, err)
		return err
	}
	defer func() { _ = it.Close() }()

	writer := fetchStreamWriter{w: w, compress: acceptsZSTD(req.Header), encode: encode}
	defer writer.release()
	for {
		b, err := it.Next(ctx)
		if errors.Is(err, io.EOF) {
			return writer.finish(req.Header)
		}
		if err != nil {
			return writer.fail(err)
		}
		if err := writer.add(r.Signal, b); err != nil {
			return err
		}
	}
}

// batchStreamBytes estimates the uncompressed payload. A large individual series can exceed the
// target to preserve the metric iterator's one-batch-per-series contract.
func batchStreamBytes(b *fetch.Batch) int64 {
	n := 256 + int64(len(b.Timestamps))*binary.MaxVarintLen64 + 8*(int64(len(b.Values))+int64(len(b.ScaleFactors)))
	for _, c := range b.Columns {
		n += int64(len(c.Name)) + 24 + int64(len(c.Int64))*binary.MaxVarintLen64 + 8*int64(len(c.Float64))
		for _, cell := range c.Bytes {
			n += int64(len(cell)) + binary.MaxVarintLen64
		}
	}
	return n
}

type fetchStreamWriter struct {
	w        http.ResponseWriter
	started  bool
	compress bool
	packed   []byte
	raw      []byte
	encode   func([]byte, []*fetch.Batch) ([]byte, error)
	pending  []*fetch.Batch
	estimate int64
}

func (s *fetchStreamWriter) add(sig signal.Signal, b *fetch.Batch) error {
	estimate := batchStreamBytes(b)
	if sig == signal.Log && estimate >= streamTargetBytes && len(b.Timestamps) > 1 {
		defer b.Release()
		if err := s.sendPending(); err != nil {
			return err
		}
		return s.writeLogFrames(b)
	}
	s.pending = append(s.pending, b)
	s.estimate += estimate
	if s.estimate >= streamTargetBytes || len(s.pending) >= streamMaxBatches {
		return s.sendPending()
	}
	return nil
}

func (s *fetchStreamWriter) release() {
	for _, b := range s.pending {
		b.Release()
	}
	clear(s.pending)
	s.pending = s.pending[:0]
	s.estimate = 0
}

func (s *fetchStreamWriter) sendPending() error {
	defer s.release()
	if len(s.pending) == 0 {
		return nil
	}
	return s.writeBatches(s.pending)
}

func (s *fetchStreamWriter) finish(h http.Header) error {
	if !s.started {
		body, err := s.encode(nil, s.pending)
		s.release()
		if err != nil {
			return s.fail(err)
		}
		_, err = s.w.Write(compressResponse(s.w, h, body))
		return err
	}
	if err := s.sendPending(); err != nil {
		return err
	}
	return s.frame(streamEnd, nil)
}

func (s *fetchStreamWriter) flush() error {
	err := http.NewResponseController(s.w).Flush()
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func (s *fetchStreamWriter) writeBatches(batches []*fetch.Batch) error {
	body, err := s.encode(s.raw[:0], batches)
	if err != nil {
		return s.fail(err)
	}
	if len(body) > math.MaxInt32 {
		return s.fail(errors.Wrap(readbudget.ErrExceeded, "fetch frame exceeds 2 GiB"))
	}
	if cap(body) <= 2*streamTargetBytes {
		s.raw = body
	}
	if err := s.writeBatchFrame(body); err != nil {
		return err
	}
	return s.flush()
}

// writeLogFrames slices a big stream's rows without splitting a row or moving it ahead of another.
func (s *fetchStreamWriter) writeLogFrames(b *fetch.Batch) error {
	chunk := fetch.Batch{Series: b.Series, Columns: make([]fetch.NamedColumn, len(b.Columns))}
	var one = []*fetch.Batch{&chunk}
	for start := 0; start < len(b.Timestamps); {
		end, size := start, int64(0)
		for end < min(start+streamLogRows, len(b.Timestamps)) && size < streamTargetBytes {
			size += binary.MaxVarintLen64 + int64(len(b.Columns))*binary.MaxVarintLen64
			for _, c := range b.Columns {
				if end < len(c.Bytes) {
					size += int64(len(c.Bytes[end]))
				}
			}
			end++
		}
		chunk.Timestamps = b.Timestamps[start:end]
		for i, c := range b.Columns {
			c.Bytes = logFrameRows(c.Bytes, start, end)
			c.Int64 = logFrameRows(c.Int64, start, end)
			c.Float64 = logFrameRows(c.Float64, start, end)
			chunk.Columns[i] = c
		}
		if err := s.writeBatches(one); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func logFrameRows[T any](col []T, start, end int) []T {
	return col[min(start, len(col)):min(end, len(col))]
}

func (s *fetchStreamWriter) writeBatchFrame(body []byte) error {
	if s.compress {
		packed := wireCompressor.Compress(s.packed[:0], body)
		// Avoid pinning a very wide series' scratch for the rest of the response.
		if cap(packed) <= 2*streamTargetBytes {
			s.packed = packed
		}
		if len(packed) < len(body) {
			return s.frame(streamZSTD, packed)
		}
	}
	return s.frame(streamRaw, body)
}

func (s *fetchStreamWriter) fail(err error) error {
	if !s.started {
		writeRPCError(s.w, err)
		return err
	}
	kind := streamError
	if errors.Is(err, readbudget.ErrExceeded) {
		kind = streamBudgetError
	}
	msg := err.Error()
	return errors.Join(err, s.frame(kind, []byte(msg[:min(len(msg), streamErrorBytes)])))
}

func (s *fetchStreamWriter) frame(kind byte, payload []byte) error {
	if len(payload) > math.MaxInt32 {
		return errors.Wrap(readbudget.ErrExceeded, "fetch frame exceeds 2 GiB")
	}
	if !s.started {
		s.w.Header().Set(fetchStreamHeader, fetchStreamVersion)
		s.started = true
	}
	var header [5]byte
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(payload)))
	if _, err := s.w.Write(header[:]); err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	_, err := s.w.Write(payload)
	return err
}

// FetchStream negotiates a lazy response for raw metric and log fetches. Old peers and small
// results may reply with the ordinary buffered format. Close the returned iterator to stop I/O.
func (f *RemoteFetcher) FetchStream(ctx context.Context, r fetch.Request) (_ fetch.Iterator, rerr error) {
	if !supportsStream(f.sig) || profile.Active(ctx) || (f.sig == signal.Log && r.Limit > 0) {
		return f.Fetch(ctx, r)
	}
	if readbudget.From(ctx) == nil {
		ctx = readbudget.With(ctx, readbudget.New(readbudget.ProcessShare(0)))
	}
	ctx, span := f.obs.Tracer.Start(ctx, "cluster.fetch", trace.WithAttributes(
		attribute.String("storage.rpc.peer", f.addr),
		attribute.String("storage.signal", f.sig.String()),
	))
	defer span.End()
	defer func() {
		if rerr != nil {
			span.RecordError(rerr)
			span.SetStatus(codes.Error, rerr.Error())
		}
	}()
	r.Signal = f.sig
	resp, err := f.openResponse(ctx, remoteFetchRequest(r), true)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK && resp.Header.Get(fetchStreamHeader) == fetchStreamVersion {
		span.SetAttributes(attribute.Bool("storage.rpc.stream", true))
		return &fetchStreamIterator{body: resp.Body, decode: f.decodeBatches, budget: readbudget.From(ctx)}, nil
	}
	defer func() { _ = resp.Body.Close() }()
	batches, err := f.decodeResponse(ctx, resp)
	if err != nil {
		return nil, err
	}
	return fetch.NewSliceIterator(batches), nil
}

type fetchStreamIterator struct {
	body    io.ReadCloser
	decode  func([]byte) ([]*fetch.Batch, error)
	budget  *readbudget.Budget
	batches []*fetch.Batch
}

var errStreamDone = errors.New("cluster: fetch stream complete")

func (s *fetchStreamIterator) Next(ctx context.Context) (*fetch.Batch, error) {
	if err := ctx.Err(); err != nil {
		_ = s.Close()
		return nil, err
	}
	if s.body == nil {
		return nil, io.EOF
	}
	for len(s.batches) == 0 {
		batches, err := s.readFrame(readbudget.With(ctx, s.budget))
		if err != nil {
			_ = s.Close()
			if errors.Is(err, errStreamDone) {
				return nil, io.EOF
			}
			if errors.Is(err, io.EOF) {
				return nil, errors.Wrap(io.ErrUnexpectedEOF, "incomplete fetch stream")
			}
			return nil, err
		}
		s.batches = batches
	}
	b := s.batches[0]
	s.batches[0] = nil
	s.batches = s.batches[1:]
	return b, nil
}

func (s *fetchStreamIterator) Close() error {
	if s.body == nil {
		return nil
	}
	for _, b := range s.batches {
		b.Release()
	}
	s.batches = nil
	err := s.body.Close()
	s.body = nil
	return err
}

func (s *fetchStreamIterator) readFrame(ctx context.Context) ([]*fetch.Batch, error) {
	var header [5]byte
	if _, err := io.ReadFull(s.body, header[:]); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, errors.Wrap(err, "fetch stream header")
	}
	kind, n := header[0], int64(binary.BigEndian.Uint32(header[1:]))
	switch kind {
	case streamEnd:
		if n != 0 {
			return nil, errors.New("cluster: invalid fetch stream terminator")
		}
		return nil, errStreamDone
	case streamError, streamBudgetError:
		if n > streamErrorBytes {
			return nil, errors.New("cluster: oversized fetch stream error")
		}
		msg := make([]byte, n)
		if _, err := io.ReadFull(s.body, msg); err != nil {
			return nil, errors.Wrap(err, "fetch stream error payload")
		}
		if kind == streamBudgetError {
			return nil, errors.Wrap(readbudget.ErrExceeded, string(msg))
		}
		return nil, errors.Errorf("cluster: fetch stream: %s", msg)
	case streamRaw, streamZSTD:
	default:
		return nil, errors.New("cluster: invalid fetch stream frame")
	}
	if n == 0 || n > math.MaxInt32 {
		return nil, errors.New("cluster: invalid fetch stream frame size")
	}
	r := &io.LimitedReader{R: s.body, N: n}
	body, release, err := readBudgetedBody(ctx, r, n, kind == streamZSTD)
	if err != nil {
		return nil, err
	}
	defer release()
	if r.N != 0 {
		return nil, errors.Wrap(io.ErrUnexpectedEOF, "fetch stream payload")
	}
	return s.decode(body)
}
