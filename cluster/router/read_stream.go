package router

import (
	"context"
	"io"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
)

func openFetchStream(query, attempt context.Context, remote *cluster.RemoteFetcher, r fetch.Request) (_ fetch.Iterator, rerr error) {
	ctx, cancel := context.WithCancel(query)
	stop := context.AfterFunc(attempt, cancel)
	defer func() {
		stop()
		if rerr != nil {
			cancel()
			if err := attempt.Err(); err != nil {
				rerr = err
			}
		}
	}()
	it, err := remote.FetchStream(ctx, r)
	if err != nil {
		return nil, err
	}

	// A complete first batch lets failover handle a broken connection before exposing rows.
	b, err := it.Next(ctx)
	if err != nil {
		_ = it.Close()
		if !errors.Is(err, io.EOF) {
			return nil, err
		}
		cancel()
		return fetch.NewSliceIterator(nil), nil
	}
	// Keep the successful body's context alive after the attempt and its timeout end.
	if !stop() {
		b.Release()
		_ = it.Close()
		return nil, attempt.Err()
	}
	return &primedFetchStream{inner: it, first: b, cancel: cancel}, nil
}

type primedFetchStream struct {
	inner  fetch.Iterator
	first  *fetch.Batch
	cancel context.CancelFunc
}

func (s *primedFetchStream) Next(ctx context.Context) (*fetch.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b := s.first; b != nil {
		s.first = nil
		return b, nil
	}
	return s.inner.Next(ctx)
}

func (s *primedFetchStream) Close() error {
	s.cancel()
	if s.first != nil {
		s.first.Release()
		s.first = nil
	}
	return s.inner.Close()
}
