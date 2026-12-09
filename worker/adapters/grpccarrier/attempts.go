package grpccarrier

import (
	"context"
	"errors"
	"fmt"
	"io"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Deliver hands execution-controller one file of an attempt on the control
// stream's connection, read from body in chunks of
// workerprotocol.FileChunkBytes; the first chunk names the attempt, the kind
// and, for an output, the recipe's id of the file. A refusal that ends the
// call while chunks are still sent is answered as the refusal.
func (s *stream) Deliver(ctx context.Context, att, kind, file string, body io.Reader) (string, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	up, err := workerv1.NewWorkerConnectionClient(s.conn).Deliver(ctx)
	if err != nil {
		return "", "", fmt.Errorf("open a file stream: %w", classify(err))
	}
	buf := make([]byte, workerprotocol.FileChunkBytes)
	for first := true; ; first = false {
		n, readErr := io.ReadFull(body, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return "", "", fmt.Errorf("read the file: %w", readErr)
		}
		if n > 0 || first {
			chunk := &workerv1.FileChunk{Data: buf[:n]}
			if first {
				chunk.Attempt, chunk.Kind, chunk.File = att, kind, file
			}
			if err := up.Send(chunk); err != nil {
				if errors.Is(err, io.EOF) {
					break // execution-controller ended the call; its answer says why
				}
				return "", "", fmt.Errorf("send the file: %w", classify(err))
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
		Version: h.GetVersion(), Size: h.GetSize()}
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
		out.Run = &protocol.Run{Attempt: r.GetAttempt(), StartBy: r.GetStartBy().AsTime(), Recipe: recipeFromProto(r.GetRecipe())}
	}
	if s := in.GetStop(); s != nil && s.GetAttempt() != "" {
		out.Stop = &protocol.Stop{Attempt: s.GetAttempt()}
	}
	if s := in.GetStopRun(); s != nil && s.GetRun() != "" {
		out.StopRun = &protocol.StopRun{Run: s.GetRun(), Attempts: s.GetAttempts()}
	}
	if c := in.GetClaim(); c != nil && c.GetAttempt() != "" {
		out.Claim = &protocol.Claim{Attempt: c.GetAttempt()}
	}
	return out
}

func recipeFromProto(r *workerv1.Recipe) recipe.Recipe {
	j := r.GetJob()
	out := recipe.Recipe{Version: r.GetVersion(), Scratch: r.GetScratch(), Job: recipe.Job{
		Name: j.GetName(), Kind: j.GetKind(), Labels: j.GetLabels(), StartTimeoutSeconds: j.GetStartTimeoutSeconds(),
		DeadlineSeconds: j.GetDeadlineSeconds(), StopOnStartError: j.GetStopOnStartError(),
	}}
	for _, c := range r.GetContainers() {
		rc := recipe.Container{Name: c.GetName(), Init: c.GetInit(), Image: c.GetImage(), Command: c.GetCommand(),
			Secrets: c.GetSecrets(), Profile: recipe.Profile(c.GetProfile())}
		for _, e := range c.GetEnv() {
			rc.Env = append(rc.Env, recipe.EnvVar{Name: e.GetName(), Value: e.GetValue()})
		}
		for _, k := range c.GetSecretKeys() {
			rc.SecretKeys = append(rc.SecretKeys, recipe.SecretKey{Env: k.GetEnv(), Secret: k.GetSecret(), Key: k.GetKey()})
		}
		for _, m := range c.GetMounts() {
			rc.Mounts = append(rc.Mounts, recipe.Mount{Scratch: m.GetScratch(), Path: m.GetPath(), ReadOnly: m.GetReadOnly()})
		}
		out.Containers = append(out.Containers, rc)
	}
	for _, f := range r.GetInputs() {
		out.Inputs = append(out.Inputs, fileFromProto(f))
	}
	for _, f := range r.GetOutputs() {
		out.Outputs = append(out.Outputs, fileFromProto(f))
	}
	return out
}

func fileFromProto(f *workerv1.RecipeFile) recipe.File {
	return recipe.File{ID: f.GetId(), Scratch: f.GetScratch(), Name: f.GetName(), Optional: f.GetOptional(), CacheKey: f.GetCacheKey()}
}

func progressToProto(p protocol.Progress) *workerv1.Progress {
	out := &workerv1.Progress{Attempt: p.Attempt, AcceptedIntent: p.AcceptedIntent, DoneUpTo: p.DoneUpTo, Snapshot: p.Snapshot}
	if r := p.Running; r != nil {
		out.Running = &workerv1.ContainerRunning{Container: r.Container, Main: r.Main, Since: timestamppb.New(r.Since)}
	}
	return out
}

func exitToProto(r attempt.Record) *workerv1.Exit {
	out := &workerv1.Exit{Version: workerprotocol.ExitVersion, Attempt: r.Attempt, Digest: r.Digest, Ending: string(r.Ending),
		Refusal: string(r.Refusal), PlatformText: r.PlatformText, LogLocation: r.LogLocation, ResultBlock: r.ResultBlock,
		LastLines: r.LastLines, JobSucceeded: r.JobSucceeded, Intent: r.Intent, DoneUpTo: r.DoneUpTo}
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
