package grpccarrier

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe/recipepb"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/ports"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Deliver hands execution-controller one file of an attempt on the control
// stream's connection: first the file's stamps, in chunks of at most
// workerprotocol.StampChunkBytes of them that carry no data, then the file,
// read from body in chunks of workerprotocol.FileChunkBytes. The first chunk
// names the attempt, the kind and, for an output, the recipe's id of the
// file. A refusal that ends the call while chunks are still sent is answered
// as the refusal.
func (s *stream) Deliver(ctx context.Context, att, kind, file string, body io.Reader, stamps []stamp.Made) (string, string, error) {
	return s.deliver(ctx, att, kind, file, body, stamps, "")
}

// AnswerRead answers a ReadLog with one Deliver of kind read_log that names
// the request as its file: body's bytes, or, when problem is set, one chunk
// that carries the problem and no byte.
func (s *stream) AnswerRead(ctx context.Context, att, request string, body io.Reader, problem string) (string, error) {
	if problem != "" {
		body = strings.NewReader("")
	}
	_, refused, err := s.deliver(ctx, att, workerprotocol.FileKindReadLog, request, body, nil, problem)
	return refused, err
}

// deliver sends one file on a Deliver call: the first chunk names the
// attempt, the kind, the file and the problem, the stamps go before the
// first byte, and the call's answer says where the file was stored or why
// it was refused.
func (s *stream) deliver(ctx context.Context, att, kind, file string, body io.Reader, stamps []stamp.Made, problem string) (string, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	up, err := workerv1.NewWorkerConnectionClient(s.conn).Deliver(ctx)
	if err != nil {
		return "", "", fmt.Errorf("open a file stream: %w", classify(err))
	}
	named := false
	// send sends c, the first chunk naming the file, and reports whether
	// execution-controller ended the call, whose answer then says why.
	send := func(c *workerv1.FileChunk) (bool, error) {
		if !named {
			c.Attempt, c.Kind, c.File, c.Problem = att, kind, file, problem
			named = true
		}
		err := up.Send(c)
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("send the file: %w", classify(err))
		}
		return false, nil
	}
	ended := false
	for _, batch := range stampChunks(stamps) {
		if ended, err = send(&workerv1.FileChunk{Stamps: batch}); err != nil {
			return "", "", err
		}
		if ended {
			break
		}
	}
	buf := make([]byte, workerprotocol.FileChunkBytes)
	for !ended {
		n, readErr := io.ReadFull(body, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return "", "", fmt.Errorf("read the file: %w", readErr)
		}
		if n > 0 || !named {
			if ended, err = send(&workerv1.FileChunk{Data: buf[:n]}); err != nil {
				return "", "", err
			}
		}
		if readErr != nil {
			break
		}
	}
	stored, err := up.CloseAndRecv()
	if err != nil {
		return "", "", fmt.Errorf("deliver the file: %w", classify(err))
	}
	return stored.GetLocation(), stored.GetRefused(), nil
}

// stampChunks splits stamps into the batches of the chunks that carry them,
// in order, each at most workerprotocol.StampChunkBytes of names and stamps.
func stampChunks(stamps []stamp.Made) [][]*workerv1.FileStamp {
	var chunks [][]*workerv1.FileStamp
	var batch []*workerv1.FileStamp
	size := 0
	for _, m := range stamps {
		n := workerprotocol.StampBytes(m.Member, m.Stamp)
		if len(batch) > 0 && size+n > workerprotocol.StampChunkBytes {
			chunks, batch, size = append(chunks, batch), nil, 0
		}
		batch = append(batch, &workerv1.FileStamp{Member: m.Member, Stamp: m.Stamp})
		size += n
	}
	if len(batch) > 0 {
		chunks = append(chunks, batch)
	}
	return chunks
}

// Fetch asks execution-controller for one input of an attempt on the control
// stream's connection: it reads the answer's header, then hands the caller a
// body that reads the data chunks as they arrive. Closing the body ends the
// call.
func (s *stream) Fetch(ctx context.Context, att, file, have string) (ports.Fetched, error) {
	ctx, cancel := context.WithCancel(ctx)
	down, err := workerv1.NewWorkerConnectionClient(s.conn).Fetch(ctx, &workerv1.FetchRequest{Attempt: att, File: file, Have: have})
	if err != nil {
		cancel()
		return ports.Fetched{}, fmt.Errorf("open a file stream: %w", classify(err))
	}
	first, err := down.Recv()
	if err != nil {
		cancel()
		return ports.Fetched{}, fmt.Errorf("fetch the file: %w", classify(err))
	}
	h := first.GetHeader()
	if h == nil {
		cancel()
		return ports.Fetched{}, errors.New("fetch the file: execution-controller's answer starts with no header")
	}
	out := ports.Fetched{Absent: h.GetAbsent(), Unchanged: h.GetUnchanged(), Refused: h.GetRefused(),
		Version: h.GetVersion(), Size: h.GetSize(), Stamp: h.GetStamp()}
	if out.Absent || out.Unchanged || out.Refused != "" {
		cancel()
		return out, nil
	}
	out.Body = &fetchBody{down: down, cancel: cancel, left: h.GetSize()}
	return out, nil
}

// fetchBody reads the data chunks of one Fetch answer; a call that ends
// before the size the header named is a read error.
type fetchBody struct {
	down    workerv1.WorkerConnection_FetchClient
	cancel  context.CancelFunc
	pending []byte
	left    uint64
}

func (b *fetchBody) Read(p []byte) (int, error) {
	for len(b.pending) == 0 {
		msg, err := b.down.Recv()
		switch {
		case errors.Is(err, io.EOF) && b.left == 0:
			return 0, io.EOF
		case errors.Is(err, io.EOF):
			return 0, fmt.Errorf("fetch the file: the answer ended %d bytes short", b.left)
		case err != nil:
			return 0, fmt.Errorf("fetch the file: %w", classify(err))
		}
		b.pending = msg.GetData()
		if uint64(len(b.pending)) > b.left {
			return 0, errors.New("fetch the file: the answer is longer than its header said")
		}
		b.left -= uint64(len(b.pending))
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	return n, nil
}

func (b *fetchBody) Close() error {
	b.cancel()
	return nil
}

// intentFromProto reads an intent; a Run whose attempt or recipe is missing,
// a Stop or a Claim that names no attempt, and a StopRun that names no run,
// are read as an intent that asks for nothing this worker knows.
func intentFromProto(in *workerv1.Intent) *protocol.Intent {
	out := &protocol.Intent{Number: in.GetNumber(), Epoch: in.GetEpoch()}
	if r := in.GetRun(); r != nil && r.GetAttempt() != "" && r.GetRecipe() != nil {
		out.Run = &protocol.Run{Attempt: r.GetAttempt(), StartBy: r.GetStartBy().AsTime(), Recipe: recipepb.FromProto(r.GetRecipe()),
			TaskAttempt: taskAttemptFromProto(r.GetTaskAttempt())}
	}
	if s := in.GetStop(); s != nil && s.GetAttempt() != "" {
		out.Stop = &protocol.Stop{Attempt: s.GetAttempt()}
	}
	if s := in.GetStopRun(); s != nil && s.GetRun() != "" {
		out.StopRun = &protocol.StopRun{Run: s.GetRun(), Attempts: s.GetAttempts()}
	}
	if c := in.GetClaim(); c != nil && c.GetAttempt() != "" {
		out.Claim = &protocol.Claim{Attempt: c.GetAttempt()}
		if j := c.GetAdoptableJob(); j != nil {
			out.Claim.Adoptable = protocol.AdoptableJob{Name: j.GetName(), Labels: j.GetLabels()}
		}
	}
	return out
}

// taskAttemptFromProto is the attempt of a task a Run names, nil when it names
// none.
func taskAttemptFromProto(a *workerv1.TaskAttempt) *protocol.TaskAttempt {
	if a == nil {
		return nil
	}
	return &protocol.TaskAttempt{Tenant: a.GetTenant(), Project: a.GetProject(), Schema: a.GetSchema(), Table: a.GetTable(),
		Schedule: a.GetSchedule(), Run: a.GetRun(), Task: a.GetTask(), Number: a.GetNumber(), Release: a.GetRelease(),
		TaskReadyAt: timeOf(a.GetTaskReadyAt()), DispatchedAt: timeOf(a.GetDispatchedAt())}
}

func progressToProto(p protocol.Progress) *workerv1.Progress {
	out := &workerv1.Progress{Attempt: p.Attempt, AcceptedIntent: p.AcceptedIntent, DoneUpTo: p.DoneUpTo, Snapshot: p.Snapshot,
		Telemetry: telemetryToProto(p.Telemetry)}
	if r := p.Running; r != nil {
		out.Running = &workerv1.ContainerRunning{Container: r.Container, Main: r.Main, Since: timestamppb.New(r.Since)}
	}
	return out
}

func telemetryToProto(t attempt.Telemetry) *workerv1.AttemptTelemetry {
	return &workerv1.AttemptTelemetry{JobCreatedAt: timestampOf(t.JobCreatedAt), PodHasMachineAt: timestampOf(t.PodHasMachineAt),
		PodName: t.PodName, MachineName: t.MachineName, MemoryLimitBytes: t.MemoryLimitBytes, MainContainerStartedAt: timestampOf(t.MainContainerStartedAt),
		CodeStartedAt: timestampOf(t.CodeStartedAt), RuntimeExitedAt: timestampOf(t.RuntimeExitedAt)}
}

func nodeTelemetryToProto(n pkgmodel.NodeTelemetry) *workerv1.NodeTelemetry {
	out := &workerv1.NodeTelemetry{CpuTime: durationOf(n.CPUTime), MemoryPeakBytes: n.MemoryPeakBytes,
		RuntimeStart: durationOf(n.RuntimeStart), WarehouseTime: durationOf(n.WarehouseTime), RuntimeWork: durationOf(n.RuntimeWork)}
	for _, t := range n.QueryTotals {
		out.QueryTotals = append(out.QueryTotals, &workerv1.QueryTotals{Kind: t.Kind, Count: t.Count, Time: durationpb.New(t.Time), Rows: t.Rows})
	}
	for _, q := range n.Queries {
		out.Queries = append(out.Queries, &workerv1.ListedQuery{Position: q.Position, Kind: q.Kind, Table: q.Table, SentAfter: durationpb.New(q.SentAfter),
			Time: durationpb.New(q.Time), Rows: q.Rows, BeforeCodeStart: q.BeforeCodeStart, Failed: q.Failed})
	}
	return out
}

// durationOf is d, unset when it is missing.
func durationOf(d *time.Duration) *durationpb.Duration {
	if d == nil {
		return nil
	}
	return durationpb.New(*d)
}

func exitToProto(r protocol.Exit) *workerv1.Exit {
	out := &workerv1.Exit{Version: workerprotocol.ExitVersion, Attempt: r.Attempt, Digest: r.Digest, Ending: string(r.Ending),
		Refusal: string(r.Refusal), PlatformText: r.PlatformText, LogLocation: r.LogLocation, ResultBlock: r.ResultBlock,
		LastLines: r.LastLines, JobSucceeded: r.JobSucceeded, Intent: r.Intent, DoneUpTo: r.DoneUpTo,
		CustomerLog: r.CustomerLog, CustomerLogComplete: r.CustomerLogComplete, Telemetry: telemetryToProto(r.Telemetry),
		NodeTelemetry: nodeTelemetryToProto(r.NodeTelemetry)}
	for _, c := range r.Containers {
		end := &workerv1.ContainerEnd{Name: c.Name, Init: c.Init, Terminated: c.Terminated, ExitCode: c.ExitCode,
			Reason: c.Reason, Message: c.Message, ResultBlock: c.ResultBlock}
		if c.StartedAt != nil {
			end.StartedAt = timestamppb.New(*c.StartedAt)
		}
		if c.FinishedAt != nil {
			end.FinishedAt = timestamppb.New(*c.FinishedAt)
		}
		out.Containers = append(out.Containers, end)
	}
	for _, o := range r.Output {
		out.Output = append(out.Output, &workerv1.OutputTotal{Container: o.Container, Bytes: o.Bytes, Complete: o.Complete})
	}
	for _, f := range r.Files {
		out.Files = append(out.Files, &workerv1.FileEnd{File: f.File, Output: f.Output, State: string(f.State),
			Detail: f.Detail, Location: f.Location})
	}
	return out
}
