package partsync

import (
	"context"
	"io"
	"math"
	"net/http"
	"strconv"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"github.com/zeebo/xxh3"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
)

const (
	streamObjectQuery = "stream"
	objectSizeHeader  = "X-Partsync-Object-Size"
)

// serveObjectStream hashes bytes as they are sent from a pinned handle. A failed
// read leaves the checksum trailer unset, so the receiver cannot publish it.
func serveObjectStream(w http.ResponseWriter, req *http.Request, be backend.Backend, key string) (bool, error) {
	r, ok, err := backend.OpenReader(req.Context(), be, key)
	if err != nil || !ok {
		return ok, err
	}
	defer func() { _ = r.Close() }()

	size := r.Size()
	if size < 0 || size == math.MaxInt64 {
		return true, errors.Errorf("invalid size %d for object %q", size, key)
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set(objectSizeHeader, strconv.FormatInt(size, 10))
	w.Header().Add("Trailer", checksumHeader)
	w.WriteHeader(http.StatusOK)
	hash := xxh3.New()
	n, err := io.Copy(io.MultiWriter(w, hash), r)
	if err != nil || n != size {
		zctx.From(req.Context()).Warn("partsync object stream incomplete",
			zap.String("key", key), zap.Int64("expected", size), zap.Int64("sent", n), zap.Error(err))
		return true, nil
	}
	w.Header().Set(checksumHeader, strconv.FormatUint(hash.Sum64(), 16))
	return true, nil
}

func (s *Syncer) fetchWriteObject(ctx context.Context, addr, part, key string) (int64, error) {
	if part == "" || !backend.StreamsWrites(s.local) {
		data, err := s.client.Fetch(ctx, addr, key)
		if err != nil {
			return 0, err
		}
		return int64(len(data)), s.writeObject(ctx, part, key, data)
	}

	resp, err := s.client.fetchObject(ctx, addr, key, true)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	size := resp.ContentLength
	if raw := resp.Header.Get(objectSizeHeader); raw != "" {
		size, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || size < 0 || size == math.MaxInt64 {
			return 0, errors.Errorf("invalid object size for %q from %q", key, addr)
		}
	}

	writer, err := backend.CreateObjectDeferred(ctx, s.local, key)
	if err != nil {
		return 0, errors.Wrapf(err, "open object %q for mirroring", key)
	}
	defer writer.Abort()
	var body io.Reader = resp.Body
	if size >= 0 && size < math.MaxInt64 {
		body = io.LimitReader(body, size+1)
	}
	hash := xxh3.New()
	n, err := io.Copy(io.MultiWriter(writer, hash), body)
	if err != nil {
		return 0, errors.Wrapf(err, "stream object %q from %q", key, addr)
	}
	if size >= 0 && n != size {
		return 0, errors.Errorf("object %q from %q: size mismatch (got %d want %d)", key, addr, n, size)
	}
	want := resp.Header.Get(checksumHeader)
	if want == "" {
		want = resp.Trailer.Get(checksumHeader)
	}
	if want == "" || want != strconv.FormatUint(hash.Sum64(), 16) {
		return 0, errors.Errorf("object %q from %q: missing or mismatched checksum", key, addr)
	}
	if err := writer.Commit(ctx); err != nil {
		return 0, errors.Wrapf(err, "commit mirrored object %q", key)
	}
	return n, nil
}
