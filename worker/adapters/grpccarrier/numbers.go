package grpccarrier

import (
	"context"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/worker/service/ports"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Numbers opens the Numbers call of an attempt on the control stream's
// connection: it sends the first message, which names the attempt, and returns
// why execution-controller refuses the call, empty when it takes it.
func (s *stream) Numbers(ctx context.Context, att string) (ports.NumbersCall, string, error) {
	call, answer, err := openAnswered(ctx, "Numbers", workerv1.NewWorkerConnectionClient(s.conn).Numbers, &workerv1.LiveNumbers{Attempt: att})
	if err != nil {
		return nil, "", err
	}
	return numbersCall{call}, answer.GetRefused(), nil
}

// numbersCall is one open Numbers call.
type numbersCall struct {
	*answeredCall[workerv1.LiveNumbers, workerv1.NumbersAnswer]
}

func (c numbersCall) Send(n pkgmodel.LiveNumbers) error {
	m := &workerv1.LiveNumbers{Stage: string(n.Stage), MemoryBytes: n.MemoryBytes, SoFar: nodeTelemetryToProto(n.SoFar), SameQueries: n.SameQueries}
	if q := n.Waiting; q != nil {
		m.Waiting = &workerv1.WaitingQuery{Position: q.Position, Kind: q.Kind, Time: durationpb.New(q.Time)}
	}
	return c.send(m)
}
