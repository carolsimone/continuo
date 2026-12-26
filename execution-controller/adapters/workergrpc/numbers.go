package workergrpc

import (
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Numbers takes the live numbers of one attempt of a worker's. It answers the first
// message, which names the attempt, with nothing, or with why it refuses the call:
// the attempt is not the worker's. The numbers of each later message take the place
// of the ones before, until the worker closed its side. Numbers of no known stage or
// over the protocol's size are INVALID_ARGUMENT. When they cannot be kept, as when
// they leave out a query list that is not held, the call ends UNAVAILABLE, and the
// worker opens a new one, whose first numbers carry the list.
func (s *Server) Numbers(stream workerv1.WorkerConnection_NumbersServer) error {
	ctx := stream.Context()
	id := identityFrom(ctx)
	log := s.logger.With("tenant", id.TenantID, "worker", id.WorkerID, "from", peerAddress(ctx))
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	refuse := func(why string) error {
		why = refusal(why)
		log.Warn("Live numbers refused", "attempt", clip(first.GetAttempt()), "reason", why)
		return stream.Send(&workerv1.NumbersAnswer{Refused: why})
	}
	if s.output == nil {
		return refuse("this worker port takes no live numbers")
	}
	attempt, err := uuid.Parse(first.GetAttempt())
	if err != nil {
		return refuse(fmt.Sprintf("attempt %q is no attempt id", clip(first.GetAttempt())))
	}
	unavailable := func(err error) error {
		log.Warn("Taking the live numbers failed; the worker opens a new call", "attempt", attempt, "error", err)
		return status.Error(codes.Unavailable, "the live numbers cannot be taken now")
	}
	why, err := s.output.OpenNumbers(ctx, id, attempt)
	if err != nil {
		return unavailable(err)
	}
	if why != "" {
		return refuse(why)
	}
	if err := stream.Send(&workerv1.NumbersAnswer{}); err != nil {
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
		size := proto.Size(m)
		if size > workerprotocol.NumbersBytes {
			return status.Errorf(codes.InvalidArgument, "live numbers of %d bytes are over %d", size, workerprotocol.NumbersBytes)
		}
		if err := s.outputBytes(ctx, id.TenantID, size); err != nil {
			return err
		}
		err = s.output.TakeNumbers(ctx, attempt, numbersFromProto(m))
		if errors.Is(err, liveoutput.ErrMalformed) {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if err != nil {
			return unavailable(err)
		}
	}
}

func numbersFromProto(m *workerv1.LiveNumbers) pkgmodel.LiveNumbers {
	out := pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStage(m.GetStage()), MemoryBytes: m.MemoryBytes, SameQueries: m.GetSameQueries()}
	if q := m.GetWaiting(); q != nil {
		out.Waiting = &pkgmodel.WaitingQuery{Position: q.GetPosition(), Kind: q.GetKind(), Time: q.GetTime().AsDuration()}
	}
	if t := nodeTelemetryFromProto(m.GetSoFar()); t != nil {
		out.SoFar = *t
	}
	return out
}
