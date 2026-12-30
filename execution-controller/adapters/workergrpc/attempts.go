package workergrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/quotas"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerfiles"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/pkg/pgtext"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe/recipepb"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Option changes how NewServer builds a Server.
type Option func(*Server)

// WithReports makes the worker port take the workers' reports (progress,
// exit records and delivered logs) through reports. Without it the port
// takes none: it logs each such message and answers Deliver with a refusal.
func WithReports(reports *workerreports.Service) Option {
	return func(s *Server) { s.reports = reports }
}

// WithMaxJobSizes stores and publishes the maximum Job size each worker tells,
// in its Hello and whenever it changes, through sizes. Without it the port
// leaves them out.
func WithMaxJobSizes(sizes *workerconn.MaxJobSizes) Option {
	return func(s *Server) { s.maxJobSizes = sizes }
}

// WithLogReads passes each Deliver of kind read_log to reads, which takes a
// worker's answer to a read of a log this instance sent it. Without it such a
// Deliver is refused.
func WithLogReads(reads *logreads.Service) Option { return func(s *Server) { s.answers = reads } }

// WithFiles makes the worker port serve the workers' files through files:
// the inputs their Jobs read (Fetch) and the outputs they write (Deliver).
// Without it the port refuses both.
func WithFiles(files *workerfiles.Service) Option {
	return func(s *Server) { s.files = files }
}

// intentRetry is how soon a control stream tries again to queue the intents
// its send queue had no room for.
const intentRetry = 100 * time.Millisecond

// intentRoom is how many places of a control stream's send queue intents
// leave free, for heartbeats, ExitStored answers and certificates.
const intentRoom = 4

// outbox sends a worker the intents of its connection: it lists them from
// above the highest number it sent (sentUpTo), queues as many as the send
// queue has room for, and keeps the rest for the next try. It sends none until
// the worker's snapshot was handled (ready).
type outbox struct {
	sessions *workerconn.Sessions
	conn     *workerconn.Connection
	log      *slog.Logger
	// sentUpTo is the highest intent number queued on the stream, or the
	// "done up to" the connection started from.
	sentUpTo uint64
	// ready is true once the end of the worker's snapshot was handled.
	ready bool
	// due is true when the worker may have intents not listed yet.
	due     bool
	backlog []domain.Intent
}

// flush lists the worker's intents when due and nothing waits, and queues
// what the send queue has room for. It reports whether intents still wait.
func (o *outbox) flush(ctx context.Context, out chan *workerv1.ToWorker) bool {
	if !o.ready {
		return false
	}
	if o.due && len(o.backlog) == 0 {
		got, err := o.sessions.Intents(ctx, o.conn, o.sentUpTo)
		switch {
		case errors.Is(err, domain.ErrLeaseLost):
			o.log.Debug("The worker's lease moved on; this connection sends no intent")
			o.due = false
		case err != nil:
			o.log.Warn("Listing the worker's intents failed; tried again at the next heartbeat interval", "error", err)
		default:
			o.backlog, o.due = got, false
		}
	}
	for len(o.backlog) > 0 && len(out) < cap(out)-intentRoom {
		in := o.backlog[0]
		o.backlog = o.backlog[1:]
		o.sentUpTo = in.Number
		msg, err := intentToProto(in, o.conn.Lease.Epoch)
		if err != nil {
			o.log.Error("An intent the worker cannot be sent is skipped", "number", in.Number, "error", err)
			continue
		}
		out <- msg
		sent := []any{"number", in.Number, "kind", in.Kind, "attempt", in.Attempt}
		if in.Kind == domain.IntentKindRun {
			sent = append(sent, "job_name", in.Recipe.Job.Name)
		}
		o.log.Info("Intent sent", sent...)
	}
	return len(o.backlog) > 0
}

// snapshot is the attempts the worker's snapshot lists, collected from the
// progress messages that carry the snapshot mark until the worker ends it.
type snapshot struct {
	listed []uuid.UUID
	done   bool
}

// note adds the attempt a snapshot progress names; one that is no attempt id
// is ignored, since no attempt of execution-controller's has that id.
func (s *snapshot) note(attempt string) {
	if id, err := uuid.Parse(attempt); err == nil {
		s.listed = append(s.listed, id)
	}
}

// snapshotDone judges the attempts the worker accepted that its snapshot does
// not list (workerreports.Service.SnapshotDone) and reports whether the
// worker's intents may be sent: they may once the snapshot was handled, or
// when the lease moved on, which ends the connection. A false answer means
// execution-controller failed on its own side, and the connection closes so
// that the worker sends its snapshot again.
func (s *Server) snapshotDone(ctx context.Context, log *slog.Logger, conn *workerconn.Connection, snap *snapshot) bool {
	if s.reports == nil {
		return true
	}
	err := s.reports.SnapshotDone(ctx, s.sessions.Instance(), conn.Lease, snap.listed)
	switch {
	case err == nil:
		log.Info("Worker snapshot handled", "attempts_listed", len(snap.listed))
		return true
	case errors.Is(err, domain.ErrLeaseLost):
		log.Debug("The worker's lease moved on; this connection judges no attempt by its snapshot")
		return true
	}
	log.Error("Handling the end of the worker's snapshot failed; closing the connection so the worker sends it again", "error", err)
	return false
}

// progress hands the worker's progress to the reports service; a malformed
// one is logged.
func (s *Server) progress(ctx context.Context, log *slog.Logger, id domain.Identity, p *workerv1.Progress) {
	if s.reports == nil {
		log.Warn("Worker sent progress, which this worker port takes none of")
		return
	}
	got, err := progressFromProto(p)
	if err != nil {
		log.Warn("Worker sent progress execution-controller cannot read", "error", err)
		return
	}
	if err := s.reports.Progress(ctx, id, got); err != nil {
		log.Error("Recording the worker's progress failed", "attempt", p.GetAttempt(), "error", err)
	}
}

// exit stores the worker's exit record and returns the ExitStored answer to
// send, or nil when it could not be stored: the worker sends it again.
func (s *Server) exit(ctx context.Context, log *slog.Logger, id domain.Identity, e *workerv1.Exit) *workerv1.ToWorker {
	if s.reports == nil {
		log.Warn("Worker sent an exit record, which this worker port takes none of")
		return nil
	}
	stored := &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_ExitStored{
		ExitStored: &workerv1.ExitStored{Attempt: e.GetAttempt(), Digest: e.GetDigest()}}}
	attempt, rec, err := exitFromProto(e)
	if err != nil {
		log.Warn("Worker sent an exit record execution-controller cannot read; it is answered stored, since it never can be",
			"attempt", e.GetAttempt(), "error", err)
		return stored
	}
	if err := s.reports.Exit(ctx, id, attempt, rec); err != nil {
		log.Error("Storing the worker's exit record failed; the worker sends it again", "attempt", attempt, "error", err)
		return nil
	}
	return stored
}

// Deliver stores a file a worker hands over for one of its attempts: the
// attempt's log (workerprotocol.FileKindLog), up to
// workerprotocol.MaxFileBytes, or an output its recipe names
// (workerprotocol.FileKindOutput), written to the store as it arrives, up to
// workerprotocol.MaxOutputBytes, each of its stamps kept beside the file or
// member it names (the stamps come in the chunks before the file's first
// byte). A file of another kind, a larger one, or one the worker may not write
// (another worker's attempt, or a file its recipe does not name as an output)
// is refused with a message; a store that fails is UNAVAILABLE, and the worker
// tries again.
func (s *Server) Deliver(stream workerv1.WorkerConnection_DeliverServer) error {
	ctx := stream.Context()
	id := identityFrom(ctx)
	log := s.logger.With("tenant", id.TenantID, "worker", id.WorkerID, "from", peerAddress(ctx))
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	release, err := s.fileStream(ctx, id.TenantID)
	if err != nil {
		return err
	}
	defer release()
	refuse := func(why string) error {
		why = refusal(why)
		log.Warn("File refused", "attempt", clip(first.GetAttempt()), "kind", clip(first.GetKind()), "file", clip(first.GetFile()), "reason", why)
		return stream.SendAndClose(&workerv1.FileStored{Refused: why})
	}
	attempt, err := uuid.Parse(first.GetAttempt())
	if err != nil {
		return refuse(fmt.Sprintf("attempt %q is no attempt id", clip(first.GetAttempt())))
	}
	switch first.GetKind() {
	case workerprotocol.FileKindLog:
		return s.deliverLog(stream, log, id, attempt, first, refuse)
	case workerprotocol.FileKindOutput:
		return s.deliverOutput(stream, log, id, attempt, first, refuse)
	case workerprotocol.FileKindReadLog:
		return s.deliverReadLog(stream, log, id, first, refuse)
	}
	return refuse(fmt.Sprintf("execution-controller takes no file of kind %q", clip(first.GetKind())))
}

// deliverLog stores the attempt's log, read whole from the stream.
func (s *Server) deliverLog(stream workerv1.WorkerConnection_DeliverServer, log *slog.Logger, id domain.Identity,
	attempt uuid.UUID, first *workerv1.FileChunk, refuse func(string) error) error {
	if s.reports == nil {
		return refuse("this worker port takes no files")
	}
	if err := s.fileBytes(stream.Context(), id.TenantID, quotas.DirectionDeliver, len(first.GetData())); err != nil {
		return err
	}
	data := append([]byte(nil), first.GetData()...)
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if len(data)+len(chunk.GetData()) > workerprotocol.MaxFileBytes {
			return refuse(fmt.Sprintf("the file is larger than %d bytes", workerprotocol.MaxFileBytes))
		}
		if err := s.fileBytes(stream.Context(), id.TenantID, quotas.DirectionDeliver, len(chunk.GetData())); err != nil {
			return err
		}
		data = append(data, chunk.GetData()...)
	}
	location, refused, err := s.reports.StoreLog(stream.Context(), id, attempt, string(data))
	if err != nil {
		log.Error("Storing a delivered log failed", "attempt", attempt, "error", err)
		return status.Error(codes.Unavailable, "execution-controller could not store the file; deliver it again")
	}
	if refused != "" {
		return refuse(refused)
	}
	log.Info("Log stored", "attempt", attempt, "bytes", len(data), "location", location)
	return stream.SendAndClose(&workerv1.FileStored{Location: location})
}

// deliverReadLog passes the worker's answer to a read of a log, as its chunks
// arrive, to the reads service, which takes it only for a read this instance
// sent that worker; nothing of it is stored.
func (s *Server) deliverReadLog(stream workerv1.WorkerConnection_DeliverServer, log *slog.Logger, id domain.Identity,
	first *workerv1.FileChunk, refuse func(string) error) error {
	if s.answers == nil {
		return refuse("this worker port reads no logs")
	}
	body := &chunkReader{stream: stream, pending: first.GetData(), done: false, take: s.deliveredBytes(id.TenantID)}
	refused, err := s.answers.Answer(stream.Context(), id, first.GetFile(), first.GetProblem(), body)
	switch {
	case refused != "":
		return refuse(refused)
	case errors.Is(err, ports.ErrLogReadClosed):
		return refuse(err.Error())
	case err != nil:
		log.Warn("Passing on a log a worker sent failed", "request", clip(first.GetFile()), "error", refusal(err.Error()))
		return status.Error(codes.Unavailable, "execution-controller could not pass the log on")
	}
	log.Info("Log passed on", "request", clip(first.GetFile()), "bytes", body.read)
	return stream.SendAndClose(&workerv1.FileStored{})
}

// clippedBytes is how much of a name a worker sent the worker port quotes in
// a refusal or log line it writes itself, and refusalBytes how long a
// refusal, or an error it logs, is at most, so none outgrows a message, or
// floods the log, however long what the worker sent is.
const (
	clippedBytes = 128
	refusalBytes = 4096
)

// clip is the start of s, at most clippedBytes, marked with "..." when s is
// longer.
func clip(s string) string { return clipTo(s, clippedBytes) }

// clipTo is the start of s, at most n bytes and never part of a character,
// marked with "..." when s is longer.
func clipTo(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}

// refusal is why, as a refusal carries it: at most refusalBytes, then "...",
// and valid UTF-8, as a proto string must be, whatever it quotes.
func refusal(why string) string {
	return strings.ToValidUTF8(clipTo(why, refusalBytes), "?")
}

// errOutputTooLarge is what reading an output past
// workerprotocol.MaxOutputBytes fails with, so nothing of it is stored.
var errOutputTooLarge = fmt.Errorf("the file is larger than %d bytes", workerprotocol.MaxOutputBytes)

// errStampsAfterData is what reading an output fails with when a chunk that
// follows a byte of the file carries stamps, which must all precede it.
var errStampsAfterData = errors.New("the delivery sends stamps after the file's first byte")

// deliverOutput stores an output of the attempt as its chunks arrive: it
// first takes the stamps of the chunks before the first that carries data,
// each of a stamp's shape and at most workerprotocol.MaxStampBytes of them,
// then stores the file.
func (s *Server) deliverOutput(stream workerv1.WorkerConnection_DeliverServer, log *slog.Logger, id domain.Identity,
	attempt uuid.UUID, first *workerv1.FileChunk, refuse func(string) error) error {
	if s.files == nil {
		return refuse("this worker port takes no outputs")
	}
	stamps := map[string]string{}
	size := 0
	chunk := first
	for {
		for _, st := range chunk.GetStamps() {
			if !workerprotocol.IsStamp(st.GetStamp()) {
				return refuse(fmt.Sprintf("the stamp of %q is no stamp", clip(st.GetMember())))
			}
			stamps[st.GetMember()] = st.GetStamp()
			size += workerprotocol.StampBytes(st.GetMember(), st.GetStamp())
		}
		if size > workerprotocol.MaxStampBytes {
			return refuse(fmt.Sprintf("the file's stamps are larger than %d bytes", workerprotocol.MaxStampBytes))
		}
		if len(chunk.GetData()) > 0 {
			break
		}
		next, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		chunk = next
	}
	body := &chunkReader{stream: stream, pending: chunk.GetData(), done: len(chunk.GetData()) == 0,
		take: s.deliveredBytes(id.TenantID)}
	location, refused, err := s.files.Store(stream.Context(), id, attempt, first.GetFile(), body, stamps)
	switch {
	case refused != "":
		return refuse(refused)
	case errors.Is(err, errOutputTooLarge):
		return refuse(errOutputTooLarge.Error())
	case errors.Is(err, errStampsAfterData):
		return refuse(errStampsAfterData.Error())
	case err != nil:
		log.Error("Storing a delivered output failed", "attempt", attempt, "file", clip(first.GetFile()), "error", refusal(err.Error()))
		return status.Error(codes.Unavailable, "execution-controller could not store the file; deliver it again")
	}
	log.Info("Output stored", "attempt", attempt, "file", clip(first.GetFile()), "bytes", body.read, "location", location)
	return stream.SendAndClose(&workerv1.FileStored{Location: location})
}

// chunkReader reads the bytes of a Deliver call's chunks as they arrive,
// failing with errOutputTooLarge past workerprotocol.MaxOutputBytes and with
// errStampsAfterData on a chunk that carries stamps. done is set once the
// call ended. take, when set, waits until the tenant's quota lets n bytes
// move: Read calls it for the bytes it returns, except those PayAhead already
// let move (paid).
type chunkReader struct {
	stream  workerv1.WorkerConnection_DeliverServer
	pending []byte
	read    int64
	done    bool
	take    func(ctx context.Context, n int) error
	paid    int64
}

var _ ports.PacedReader = (*chunkReader)(nil)

// deliveredBytes is a chunkReader's take for a delivery of tenant's worker:
// it waits until tenant's quota lets n bytes move.
func (s *Server) deliveredBytes(tenant string) func(ctx context.Context, n int) error {
	return func(ctx context.Context, n int) error { return s.fileBytes(ctx, tenant, quotas.DirectionDeliver, n) }
}

// PayAhead waits until the tenant's quota lets the next n bytes move, a file
// chunk at a time, or until ctx ends, so Read waits for none of them.
func (r *chunkReader) PayAhead(ctx context.Context, n int64) error {
	if r.take == nil {
		return nil
	}
	for n > 0 {
		piece := workerprotocol.FileChunkBytes
		if n < int64(piece) {
			piece = int(n)
		}
		if err := r.take(ctx, piece); err != nil {
			return err
		}
		r.paid += int64(piece)
		n -= int64(piece)
	}
	return nil
}

func (r *chunkReader) Read(p []byte) (int, error) {
	for len(r.pending) == 0 {
		if r.done {
			return 0, io.EOF
		}
		chunk, err := r.stream.Recv()
		if errors.Is(err, io.EOF) {
			r.done = true
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		if len(chunk.GetStamps()) > 0 {
			return 0, errStampsAfterData
		}
		r.pending = chunk.GetData()
	}
	n := min(len(p), len(r.pending))
	if err := r.pay(n); err != nil {
		return 0, err
	}
	copy(p, r.pending[:n])
	r.pending = r.pending[n:]
	if r.read += int64(n); r.read > workerprotocol.MaxOutputBytes {
		return 0, errOutputTooLarge
	}
	return n, nil
}

// pay waits until the tenant's quota lets the n bytes Read returns move,
// spending first what PayAhead already let move.
func (r *chunkReader) pay(n int) error {
	if r.take == nil {
		return nil
	}
	if r.paid >= int64(n) {
		r.paid -= int64(n)
		return nil
	}
	rest := int64(n) - r.paid
	r.paid = 0
	return r.take(r.stream.Context(), int(rest))
}

// Fetch sends a worker one input of one of its attempts: a header (absent,
// unchanged since the version the worker keeps, refused, or the file's
// version and size), carrying the stamp kept beside the file, then the
// file's bytes in chunks of workerprotocol.FileChunkBytes. A store that fails
// is UNAVAILABLE, and the worker tries again.
func (s *Server) Fetch(req *workerv1.FetchRequest, stream workerv1.WorkerConnection_FetchServer) error {
	ctx := stream.Context()
	id := identityFrom(ctx)
	log := s.logger.With("tenant", id.TenantID, "worker", id.WorkerID, "attempt", clip(req.GetAttempt()), "file", clip(req.GetFile()))
	header := func(h *workerv1.FetchHeader) error {
		h.Refused = refusal(h.GetRefused())
		return stream.Send(&workerv1.FetchChunk{Body: &workerv1.FetchChunk_Header{Header: h}})
	}
	if s.files == nil {
		return header(&workerv1.FetchHeader{Refused: "this worker port serves no files"})
	}
	attempt, err := uuid.Parse(req.GetAttempt())
	if err != nil {
		return header(&workerv1.FetchHeader{Refused: fmt.Sprintf("attempt %q is no attempt id", clip(req.GetAttempt()))})
	}
	release, err := s.fileStream(ctx, id.TenantID)
	if err != nil {
		return err
	}
	defer release()
	opened, err := s.files.Open(ctx, id, attempt, req.GetFile(), req.GetHave())
	switch {
	case err != nil:
		log.Error("Opening an input for the worker failed", "error", refusal(err.Error()))
		return status.Error(codes.Unavailable, "execution-controller could not read the file; fetch it again")
	case opened.Refused != "":
		log.Warn("Input refused", "reason", refusal(opened.Refused))
		return header(&workerv1.FetchHeader{Refused: opened.Refused})
	case opened.Absent:
		return header(&workerv1.FetchHeader{Absent: true})
	case opened.Unchanged:
		return header(&workerv1.FetchHeader{Unchanged: true, Version: opened.Version, Size: opened.Size, Stamp: opened.Stamp})
	}
	defer func() { _ = opened.Body.Close() }()
	if err := header(&workerv1.FetchHeader{Version: opened.Version, Size: opened.Size, Stamp: opened.Stamp}); err != nil {
		return err
	}
	buf := make([]byte, workerprotocol.FileChunkBytes)
	for sent := int64(0); ; {
		n, readErr := io.ReadFull(opened.Body, buf)
		if n > 0 {
			if err := s.fileBytes(ctx, id.TenantID, quotas.DirectionFetch, n); err != nil {
				return err
			}
			if err := stream.Send(&workerv1.FetchChunk{Body: &workerv1.FetchChunk_Data{Data: buf[:n]}}); err != nil {
				return err
			}
			sent += int64(n)
		}
		switch {
		case errors.Is(readErr, io.EOF), errors.Is(readErr, io.ErrUnexpectedEOF):
			log.Info("Input sent", "bytes", sent, "version", opened.Version)
			return nil
		case errors.Is(readErr, ports.ErrFileUnreadable):
			log.Error("An input does not open with its tenant's key", "bytes", sent, "error", readErr)
			return status.Errorf(codes.DataLoss, "the file does not open with its tenant's key after %d bytes", sent)
		case readErr != nil:
			log.Error("Reading an input for the worker failed", "error", readErr)
			return status.Error(codes.Unavailable, "execution-controller could not read the file; fetch it again")
		}
	}
}

// intentToProto is the message that sends in, numbered and at epoch; it
// reports an intent of a kind this protocol does not carry.
func intentToProto(in domain.Intent, epoch uint64) (*workerv1.ToWorker, error) {
	out := &workerv1.Intent{Number: in.Number, Epoch: epoch}
	switch in.Kind {
	case domain.IntentKindRun:
		out.Kind = &workerv1.Intent_Run{Run: &workerv1.Run{
			Attempt: in.Attempt.String(), StartBy: timestamppb.New(in.StartBy), Recipe: recipepb.ToProto(in.Recipe),
			TaskAttempt: taskAttemptToProto(in.TaskAttempt),
		}}
	case domain.IntentKindStop:
		out.Kind = &workerv1.Intent_Stop{Stop: &workerv1.Stop{Attempt: in.Attempt.String()}}
	case domain.IntentKindClaim:
		out.Kind = &workerv1.Intent_Claim{Claim: &workerv1.Claim{Attempt: in.Attempt.String(),
			AdoptableJob: &workerv1.AdoptableJob{Name: in.Adoptable.Name, Labels: in.Adoptable.Labels}}}
	case domain.IntentKindStopRun:
		attempts := make([]string, len(in.Attempts))
		for i, a := range in.Attempts {
			attempts[i] = a.String()
		}
		out.Kind = &workerv1.Intent_StopRun{StopRun: &workerv1.StopRun{Run: in.Run.String(), Attempts: attempts}}
	default:
		return nil, fmt.Errorf("intent %d is of kind %q, which the worker protocol does not carry", in.Number, in.Kind)
	}
	return &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Intent{Intent: out}}, nil
}

// taskAttemptToProto names the attempt of a task a Run runs, nil for the Run of
// any other Job.
func taskAttemptToProto(a *domain.TaskAttempt) *workerv1.TaskAttempt {
	if a == nil {
		return nil
	}
	return &workerv1.TaskAttempt{Tenant: a.TenantID, Project: a.ProjectName, Schema: a.SchemaName, Table: a.TableName,
		Schedule: a.ScheduleName, Run: a.RunID, Task: a.TaskID, Number: num.ClampInt32(a.Number), Release: a.ReleaseID,
		TaskReadyAt: timeToProto(a.TaskReadyAt), DispatchedAt: timeToProto(a.DispatchedAt)}
}

func progressFromProto(p *workerv1.Progress) (domain.Progress, error) {
	attempt, err := uuid.Parse(p.GetAttempt())
	if err != nil {
		return domain.Progress{}, fmt.Errorf("attempt %q: %w", p.GetAttempt(), err)
	}
	out := domain.Progress{Attempt: attempt, AcceptedIntent: p.GetAcceptedIntent(), DoneUpTo: p.GetDoneUpTo(), Snapshot: p.GetSnapshot(),
		Telemetry: telemetryFromProto(p.GetTelemetry())}
	if r := p.GetRunning(); r != nil {
		out.Running = &domain.ContainerRunning{Container: r.GetContainer(), Main: r.GetMain(), Since: r.GetSince().AsTime()}
	}
	return out, nil
}

// telemetryFromProto is the attempt's moments the worker told, where its pod runs
// and how much memory it may use.
func telemetryFromProto(t *workerv1.AttemptTelemetry) domain.Telemetry {
	return domain.Telemetry{JobCreatedAt: timeFromProto(t.GetJobCreatedAt()), PodHasMachineAt: timeFromProto(t.GetPodHasMachineAt()),
		PodName: t.GetPodName(), MachineName: t.GetMachineName(), MemoryLimitBytes: t.GetMemoryLimitBytes(),
		MainContainerStartedAt: timeFromProto(t.GetMainContainerStartedAt()),
		CodeStartedAt:          timeFromProto(t.GetCodeStartedAt()), RuntimeExitedAt: timeFromProto(t.GetRuntimeExitedAt())}
}

// nodeTelemetryFromProto is what the worker says an attempt's node telemetry adds up
// to, nil when it tells nothing of it.
func nodeTelemetryFromProto(t *workerv1.NodeTelemetry) *pkgmodel.NodeTelemetry {
	if proto.Size(t) == 0 {
		return nil
	}
	out := &pkgmodel.NodeTelemetry{CPUTime: lengthFromProto(t.GetCpuTime()), MemoryPeakBytes: t.MemoryPeakBytes,
		RuntimeStart: lengthFromProto(t.GetRuntimeStart()), WarehouseTime: lengthFromProto(t.GetWarehouseTime()),
		RuntimeWork: lengthFromProto(t.GetRuntimeWork())}
	for _, q := range t.GetQueryTotals() {
		out.QueryTotals = append(out.QueryTotals, pkgmodel.QueryTotals{Kind: q.GetKind(), Count: q.GetCount(), Time: q.GetTime().AsDuration(), Rows: q.Rows})
	}
	for _, q := range t.GetQueries() {
		out.Queries = append(out.Queries, pkgmodel.ListedQuery{Position: q.GetPosition(), Kind: q.GetKind(), Table: q.GetTable(),
			SentAfter: q.GetSentAfter().AsDuration(), Time: q.GetTime().AsDuration(), Rows: q.Rows,
			BeforeCodeStart: q.GetBeforeCodeStart(), Failed: q.GetFailed()})
	}
	return out
}

// lengthFromProto is the length of time d carries, nil when the worker left it
// unset.
func lengthFromProto(d *durationpb.Duration) *time.Duration {
	if d == nil {
		return nil
	}
	return new(d.AsDuration())
}

// timeToProto is t as the protocol carries it, unset when t is nil.
func timeToProto(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// timeFromProto is the time ts carries, nil when the worker left it unset.
func timeFromProto(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	return &t
}

// storableBlock is a result block with no zero byte. A block is JSON, which
// writes one of its message as an escape that becomes a zero byte again once the
// block is read, so both forms are replaced.
func storableBlock(block string) string { return string(pgtext.JSON([]byte(pgtext.Text(block)))) }

// exitFromProto reads an exit record. A container may print a zero byte, which
// Postgres cannot store, so each text that comes from a container or from
// Kubernetes has U+FFFD in place of it (pgtext).
func exitFromProto(e *workerv1.Exit) (uuid.UUID, model.ExitRecord, error) {
	attempt, err := uuid.Parse(e.GetAttempt())
	if err != nil {
		return uuid.Nil, model.ExitRecord{}, fmt.Errorf("attempt %q: %w", e.GetAttempt(), err)
	}
	rec := model.ExitRecord{
		Ending: pkgmodel.WorkerEnding(e.GetEnding()), Refusal: pkgmodel.WorkerRefusal(e.GetRefusal()),
		PlatformText: pgtext.Text(e.GetPlatformText()), ResultBlock: storableBlock(e.GetResultBlock()), LastLines: pgtext.Text(e.GetLastLines()),
		JobSucceeded: e.GetJobSucceeded(), LogLocation: e.GetLogLocation(), Digest: e.GetDigest(),
		CustomerLog: e.GetCustomerLog(), CustomerLogComplete: e.GetCustomerLogComplete(),
		Intent: e.GetIntent(), DoneUpTo: e.GetDoneUpTo(), Telemetry: telemetryFromProto(e.GetTelemetry()),
		NodeTelemetry: nodeTelemetryFromProto(e.GetNodeTelemetry()),
	}
	for _, c := range e.GetContainers() {
		end := model.ContainerEnd{Name: c.GetName(), Init: c.GetInit(), Terminated: c.GetTerminated(),
			ExitCode: c.GetExitCode(), Reason: pgtext.Text(c.GetReason()), Message: pgtext.Text(c.GetMessage()), ResultBlock: storableBlock(c.GetResultBlock()),
			StartedAt: timeFromProto(c.GetStartedAt()), FinishedAt: timeFromProto(c.GetFinishedAt())}
		rec.Containers = append(rec.Containers, end)
	}
	for _, f := range e.GetFiles() {
		rec.Files = append(rec.Files, model.FileEnd{File: f.GetFile(), Output: f.GetOutput(),
			State: pkgmodel.WorkerFileState(f.GetState()), Detail: pgtext.Text(f.GetDetail()), Location: f.GetLocation()})
	}
	return attempt, rec, nil
}
