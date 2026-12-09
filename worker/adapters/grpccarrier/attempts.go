package grpccarrier

import (
	"context"
	"fmt"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Deliver hands execution-controller one file of an attempt on the control
// stream's connection, in chunks of workerprotocol.FileChunkBytes.
func (s *stream) Deliver(ctx context.Context, att, kind string, data []byte) (string, string, error) {
	up, err := workerv1.NewWorkerConnectionClient(s.conn).Deliver(ctx)
	if err != nil {
		return "", "", fmt.Errorf("open a file stream: %w", classify(err))
	}
	first := true
	for first || len(data) > 0 {
		n := min(len(data), workerprotocol.FileChunkBytes)
		chunk := &workerv1.FileChunk{Data: data[:n]}
		if first {
			chunk.Attempt, chunk.Kind = att, kind
		}
		if err := up.Send(chunk); err != nil {
			return "", "", fmt.Errorf("send the file: %w", classify(err))
		}
		data, first = data[n:], false
	}
	stored, err := up.CloseAndRecv()
	if err != nil {
		return "", "", fmt.Errorf("deliver the file: %w", classify(err))
	}
	return stored.GetLocation(), stored.GetRefused(), nil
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
	return out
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
	return out
}
