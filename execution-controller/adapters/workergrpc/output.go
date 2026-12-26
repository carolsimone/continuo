package workergrpc

import (
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
)

// WithLiveOutput makes the worker port take the live output of the workers'
// attempts (Output) and their live numbers (Numbers) through live. Without it
// the port refuses every one of those calls.
func WithLiveOutput(live *liveoutput.Service) Option {
	return func(s *Server) { s.output = live }
}

// Output takes what one container of a worker's attempt prints: it answers
// the first message with what the live buffer holds of the container, or why
// it refuses the call (another worker's attempt, a container name Kubernetes
// would not take), then puts each later message into the buffer, and ends
// the call once the worker closed its side. A chunk over the protocol's size
// is INVALID_ARGUMENT; a buffer that fails is UNAVAILABLE, and the worker
// opens a new call.
func (s *Server) Output(stream workerv1.WorkerConnection_OutputServer) error {
	ctx := stream.Context()
	id := identityFrom(ctx)
	log := s.logger.With("tenant", id.TenantID, "worker", id.WorkerID, "from", peerAddress(ctx))
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	refuse := func(why string) error {
		why = refusal(why)
		log.Warn("Live output refused", "attempt", clip(first.GetAttempt()), "container", clip(first.GetContainer()), "reason", why)
		return stream.Send(&workerv1.OutputAnswer{Refused: why})
	}
	if s.output == nil {
		return refuse("this worker port takes no live output")
	}
	attempt, err := uuid.Parse(first.GetAttempt())
	if err != nil {
		return refuse(fmt.Sprintf("attempt %q is no attempt id", clip(first.GetAttempt())))
	}
	container := first.GetContainer()
	held, why, err := s.output.Open(ctx, id, attempt, container, first.GetStartedAt().AsTime())
	if err != nil {
		log.Warn("Opening the live output failed; the worker opens a new call", "attempt", attempt, "error", err)
		return status.Error(codes.Unavailable, "the live output cannot be taken now")
	}
	if why != "" {
		return refuse(why)
	}
	if err := stream.Send(&workerv1.OutputAnswer{StoredUpTo: held.UpTo, Ended: held.Ended}); err != nil {
		return err
	}
	for {
		m, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.outputBytes(ctx, id.TenantID, len(m.GetData())); err != nil {
			return err
		}
		var pieces []model.OutputPiece
		if len(m.GetData()) > 0 {
			pieces = append(pieces, model.OutputPiece{Container: container, Kind: model.OutputPrinted, Offset: m.GetOffset(), Data: m.GetData()})
		}
		if e := m.GetEnd(); e != nil {
			ended := model.OutputPiece{Container: container, Kind: model.OutputEnded, ExitCode: e.GetExitCode(), Reason: e.GetReason()}
			if at := timeFromProto(e.GetFinishedAt()); at != nil {
				ended.At = *at
			}
			pieces = append(pieces, ended)
		}
		for _, p := range pieces {
			err := s.output.Take(ctx, attempt, p)
			if errors.Is(err, liveoutput.ErrMalformed) {
				return status.Error(codes.InvalidArgument, err.Error())
			}
			if err != nil {
				log.Warn("Taking the live output failed; the worker opens a new call", "attempt", attempt, "error", err)
				return status.Error(codes.Unavailable, "the live output cannot be taken now")
			}
		}
	}
}
