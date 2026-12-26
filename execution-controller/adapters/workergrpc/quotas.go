package workergrpc

import (
	"context"

	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/execution-controller/service/quotas"
)

// WithQuotas holds each tenant's worker to its tenant's quota on the calls
// that move files (Fetch and Deliver: a stream each while the call runs, and
// the bytes of its file), live output and live numbers (Output and Numbers:
// their bytes, as one). A call over its tenant's quota waits, so only that
// tenant's worker slows down. Without it the port holds no tenant to a quota.
func WithQuotas(limiter *quotas.Limiter) Option {
	return func(s *Server) { s.quotas = limiter }
}

// fileStream takes one of tenant's file streams for a Fetch or Deliver call,
// waiting while the tenant holds all of them; release gives it back. A call
// that ends while it waits is answered with its context's error.
func (s *Server) fileStream(ctx context.Context, tenant string) (release func(), err error) {
	if s.quotas == nil {
		return func() {}, nil
	}
	release, err = s.quotas.FileStream(ctx, tenant)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return release, nil
}

// fileBytes waits until tenant's quota lets n more bytes of a file move in
// direction (quotas.DirectionFetch or quotas.DirectionDeliver).
func (s *Server) fileBytes(ctx context.Context, tenant, direction string, n int) error {
	if s.quotas == nil || n == 0 {
		return nil
	}
	if err := s.quotas.FileBytes(ctx, tenant, direction, n); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// outputBytes waits until tenant's quota lets n more bytes of its
// containers' live output, or of its attempts' live numbers, move.
func (s *Server) outputBytes(ctx context.Context, tenant string, n int) error {
	if s.quotas == nil || n == 0 {
		return nil
	}
	if err := s.quotas.OutputBytes(ctx, tenant, n); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}
