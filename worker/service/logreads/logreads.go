// Package logreads answers execution-controller's ReadLog: it sends the full
// log of one attempt, which the worker wrote into the customer's bucket, for
// a person who opens it. A log the worker still keeps as a log backup in its
// file folder, because the bucket did not take it yet, is read from there.
// The worker reads only a log under its own prefix of its own bucket, and
// stores nothing of what it sends.
package logreads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Service answers ReadLog; it implements ports.LogReads.
type Service struct {
	bucket ports.LogBucket
	spool  ports.LogSpool
	logger *slog.Logger
}

var _ ports.LogReads = (*Service)(nil)

// New returns a Service that reads logs from bucket, or spool while it holds
// them.
func New(bucket ports.LogBucket, spool ports.LogSpool, logger *slog.Logger) *Service {
	return &Service{bucket: bucket, spool: spool, logger: logger}
}

// Read answers read, through answer, with the log it names, or with why it
// cannot.
func (s *Service) Read(ctx context.Context, read protocol.ReadLog, answer ports.LogReader) {
	body, problem := s.open(ctx, read.Location)
	if body != nil {
		defer func() { _ = body.Close() }()
	} else {
		body = io.NopCloser(strings.NewReader(""))
	}
	refused, err := answer.AnswerRead(ctx, read.Attempt, read.Request, body, problem)
	switch {
	case err != nil:
		s.logger.Warn("Sending a log execution-controller asked for failed", "request", read.Request, "attempt", read.Attempt,
			"location", read.Location, "error", err)
	case refused != "":
		s.logger.Warn("execution-controller refused a log it asked for", "request", read.Request, "attempt", read.Attempt,
			"reason", refused)
	case problem != "":
		s.logger.Warn("A log execution-controller asked for cannot be sent", "request", read.Request, "attempt", read.Attempt,
			"problem", problem)
	default:
		s.logger.Info("Sent a log execution-controller asked for", "request", read.Request, "attempt", read.Attempt,
			"location", read.Location)
	}
}

// open opens the log at location, or says why it cannot.
func (s *Service) open(ctx context.Context, location string) (io.ReadCloser, string) {
	key, ok := s.bucket.KeyOf(location)
	if !ok {
		return nil, fmt.Sprintf("the log %q does not lie under the worker's log prefix", location)
	}
	r, err := s.spool.Open(key)
	switch {
	case err == nil:
		return r, ""
	case !errors.Is(err, ports.ErrLogNotFound):
		return nil, fmt.Sprintf("cannot read the worker's log backup of %s: %v", location, err)
	}
	r, err = s.bucket.Read(ctx, key)
	switch {
	case errors.Is(err, ports.ErrLogNotFound):
		return nil, "the customer's bucket holds no log at " + location
	case err != nil:
		return nil, fmt.Sprintf("cannot read %s: %v", location, err)
	}
	return r, ""
}
