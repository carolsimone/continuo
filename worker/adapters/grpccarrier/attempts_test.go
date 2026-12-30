package grpccarrier_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Deliver stores what the worker delivers and answers the location
// files/<attempt>/<bytes>, with every chunk's bytes joined.
func (f *fakeEC) Deliver(s workerv1.WorkerConnection_DeliverServer) error {
	var att string
	var data []byte
	for {
		c, err := s.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		f.mu.Lock()
		f.delivered = append(f.delivered, c)
		f.mu.Unlock()
		if c.GetAttempt() != "" {
			att = c.GetAttempt()
		}
		data = append(data, c.GetData()...)
	}
	return s.SendAndClose(&workerv1.FileStored{Location: "files/" + att + "/" + strconv.Itoa(len(data))})
}

// Fetch serves f.fetchable: a file the fake holds, at version v1, with the
// stamp "stamp-of-<file>", in chunks of workerprotocol.FileChunkBytes;
// "unchanged", with the stamp, for a request that has v1; absent for one it
// does not hold.
func (f *fakeEC) Fetch(req *workerv1.FetchRequest, s workerv1.WorkerConnection_FetchServer) error {
	data, ok := f.fetchable[req.GetFile()]
	h := &workerv1.FetchHeader{Version: "v1", Size: uint64(len(data)), Stamp: "stamp-of-" + req.GetFile()}
	switch {
	case !ok:
		h = &workerv1.FetchHeader{Absent: true}
	case req.GetHave() == "v1":
		h = &workerv1.FetchHeader{Unchanged: true, Version: "v1", Stamp: "stamp-of-" + req.GetFile()}
	}
	if err := s.Send(&workerv1.FetchChunk{Body: &workerv1.FetchChunk_Header{Header: h}}); err != nil || h.GetAbsent() || h.GetUnchanged() {
		return err
	}
	if f.fetchGate != nil {
		<-f.fetchGate
	}
	for len(data) > 0 {
		n := min(len(data), workerprotocol.FileChunkBytes)
		if err := s.Send(&workerv1.FetchChunk{Body: &workerv1.FetchChunk_Data{Data: data[:n]}}); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

// A Run intent reaches the worker with its whole recipe; the worker's
// progress and exit record reach execution-controller with every field; and
// a file crosses in chunks on the stream's connection.
func TestRunsProgressExitsAndFilesCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	startBy := time.Date(2026, 12, 6, 10, 17, 1, 0, time.UTC)
	ready, dispatched := startBy.Add(-15*time.Minute), startBy.Add(-14*time.Minute)
	r := recipe.Recipe{Version: 2, Scratch: []string{"parse-cache"}, Job: recipe.Job{Name: "job-1", Kind: "task", Project: "sales",
		Labels: map[string]string{"app": "dbt-job"}, StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true},
		Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Command: []string{"dbt", "run"},
			Env:    []recipe.EnvVar{{Name: "TASK_ID", Value: "t"}},
			Roles:  []recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-fx"}, {Name: pkgmodel.SecretRoleWarehouse}},
			Mounts: []recipe.Mount{{Scratch: "parse-cache", Path: "/project/target", ReadOnly: true}}, Profile: recipe.ProfileBase}}}
	f.afterWelcome = []*workerv1.ToWorker{
		{Protocol: 1, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{Number: 7, Epoch: 3, Kind: &workerv1.Intent_Run{Run: &workerv1.Run{
			Attempt: "a-7", StartBy: timestamppb.New(startBy), Recipe: &workerv1.Recipe{Version: 2, Scratch: r.Scratch,
				Job: &workerv1.RecipeJob{Name: "job-1", Kind: "task", Project: "sales", Labels: r.Job.Labels, StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true},
				Containers: []*workerv1.RecipeContainer{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Command: []string{"dbt", "run"},
					Env:    []*workerv1.EnvVar{{Name: "TASK_ID", Value: "t"}},
					Roles:  []*workerv1.RecipeRole{{Name: "api_secret", Secret: "continuo-api-fx"}, {Name: "warehouse"}},
					Mounts: []*workerv1.Mount{{Scratch: "parse-cache", Path: "/project/target", ReadOnly: true}}, Profile: "base"}}},
			TaskAttempt: &workerv1.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: "fct_orders", Schedule: "daily",
				Run: "r-1", Task: "t-1", Number: 2, Release: "rel-9", TaskReadyAt: timestamppb.New(ready), DispatchedAt: timestamppb.New(dispatched)},
		}}}}},
		{Protocol: 1, Body: &workerv1.ToWorker_ExitStored{ExitStored: &workerv1.ExitStored{Attempt: "a-6", Digest: "sha256:6"}}},
		{Protocol: 1, Body: &workerv1.ToWorker_ReadLog{ReadLog: &workerv1.ReadLog{Request: "r-1", Attempt: "a-5",
			Location: "s3://acme-logs/continuo-logs/job-5/a-5/dbt-job.log"}}},
	}
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	in, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, in.Intent)
	assert.Equal(t, &protocol.Intent{Number: 7, Epoch: 3, Run: &protocol.Run{Attempt: "a-7", StartBy: startBy, Recipe: r,
		TaskAttempt: &protocol.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: "fct_orders", Schedule: "daily",
			Run: "r-1", Task: "t-1", Number: 2, Release: "rel-9", TaskReadyAt: ready, DispatchedAt: dispatched}}}, in.Intent)
	stored, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, &protocol.ExitStored{Attempt: "a-6", Digest: "sha256:6"}, stored.ExitStored)
	read, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, &protocol.ReadLog{Request: "r-1", Attempt: "a-5", Location: "s3://acme-logs/continuo-logs/job-5/a-5/dbt-job.log"},
		read.ReadLog)

	at := time.Date(2026, 12, 6, 10, 4, 51, 0, time.UTC)
	rec := attempt.Record{Attempt: "a-7", Intent: 7, DoneUpTo: 7, Ending: pkgmodel.WorkerEndingRefused,
		Refusal: pkgmodel.WorkerRefusalRecipeUnsupported, PlatformText: "text", LogLocation: "logs/x", ResultBlock: "{}",
		LastLines: "last", JobSucceeded: true, Digest: "sha256:d", CustomerLog: "s3://acme-logs/continuo-logs/job-1/a-7/dbt-job.log",
		CustomerLogComplete: true,
		Containers: []attempt.ContainerEnd{{Name: "dbt-job", Init: true, Terminated: true, ExitCode: 3, Reason: "Error", Message: "m", StartedAt: &at, FinishedAt: &at,
			ResultBlock: `{"op": "dependents_check"}`}},
		Output: []attempt.OutputTotal{{Container: "dbt-job", Bytes: 9, Complete: true}}}
	createdAt, machineAt := at.Add(123*time.Millisecond), at.Add(456*time.Millisecond)
	startedAt, codeAt, exitedAt := at.Add(1789*time.Millisecond), at.Add(2*time.Second), at.Add(9*time.Second)
	rec.Telemetry = attempt.Telemetry{JobCreatedAt: createdAt, PodHasMachineAt: machineAt, PodName: "job-1-x7k2p", MachineName: "machine-3", MemoryLimitBytes: 1 << 30,
		MainContainerStartedAt: startedAt, CodeStartedAt: codeAt, RuntimeExitedAt: exitedAt}
	rec.NodeTelemetry = pkgmodel.NodeTelemetry{CPUTime: new(4 * time.Second), MemoryPeakBytes: new(int64(900)),
		RuntimeStart: new(1250 * time.Millisecond), WarehouseTime: new(6 * time.Second), RuntimeWork: new(1750 * time.Microsecond),
		QueryTotals: []pkgmodel.QueryTotals{{Kind: "INSERT", Count: 1, Time: 5 * time.Second, Rows: new(int64(0))}, {Kind: "SHOW", Count: 2, Time: time.Second}},
		Queries: []pkgmodel.ListedQuery{{Position: 2, Kind: "SHOW", SentAfter: time.Second, Time: 750 * time.Millisecond, BeforeCodeStart: true},
			{Position: 3, Kind: "INSERT", Table: "analytics.orders", SentAfter: 2 * time.Second, Time: 5 * time.Second, Rows: new(int64(1200)), Failed: true}}}
	require.NoError(t, stream.Send(protocol.Outgoing{Progress: &protocol.Progress{Attempt: "a-7", AcceptedIntent: 7, DoneUpTo: 7,
		Running: &protocol.ContainerRunning{Container: "dbt-job", Main: true, Since: at}, Telemetry: rec.Telemetry}}))
	require.NoError(t, stream.Send(protocol.Outgoing{Exit: &protocol.Exit{Record: rec}}))
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.progress) == 1 && len(f.exits) == 1
	}, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	p, e := f.progress[0], f.exits[0]
	f.mu.Unlock()
	assert.Equal(t, "a-7", p.GetAttempt())
	assert.Equal(t, uint64(7), p.GetAcceptedIntent())
	assert.Equal(t, uint64(7), p.GetDoneUpTo())
	assert.Equal(t, at, p.GetRunning().GetSince().AsTime())
	assert.True(t, p.GetRunning().GetMain())
	for _, told := range []*workerv1.AttemptTelemetry{p.GetTelemetry(), e.GetTelemetry()} {
		assert.Equal(t, createdAt, told.GetJobCreatedAt().AsTime())
		assert.Equal(t, machineAt, told.GetPodHasMachineAt().AsTime())
		assert.Equal(t, []string{"job-1-x7k2p", "machine-3"}, []string{told.GetPodName(), told.GetMachineName()})
		assert.Equal(t, int64(1<<30), told.GetMemoryLimitBytes())
		assert.Equal(t, []time.Time{startedAt, codeAt, exitedAt},
			[]time.Time{told.GetMainContainerStartedAt().AsTime(), told.GetCodeStartedAt().AsTime(), told.GetRuntimeExitedAt().AsTime()})
	}
	numbers := &workerv1.NodeTelemetry{CpuTime: durationpb.New(4 * time.Second), MemoryPeakBytes: new(int64(900)),
		RuntimeStart: durationpb.New(1250 * time.Millisecond), WarehouseTime: durationpb.New(6 * time.Second), RuntimeWork: durationpb.New(1750 * time.Microsecond),
		QueryTotals: []*workerv1.QueryTotals{{Kind: "INSERT", Count: 1, Time: durationpb.New(5 * time.Second), Rows: new(int64(0))},
			{Kind: "SHOW", Count: 2, Time: durationpb.New(time.Second)}},
		Queries: []*workerv1.ListedQuery{
			{Position: 2, Kind: "SHOW", SentAfter: durationpb.New(time.Second), Time: durationpb.New(750 * time.Millisecond), BeforeCodeStart: true},
			{Position: 3, Kind: "INSERT", Table: "analytics.orders", SentAfter: durationpb.New(2 * time.Second), Time: durationpb.New(5 * time.Second),
				Rows: new(int64(1200)), Failed: true}}}
	assert.True(t, proto.Equal(numbers, e.GetNodeTelemetry()), "%v", e.GetNodeTelemetry())
	assert.Equal(t, workerprotocol.ExitVersion, e.GetVersion())
	assert.Equal(t, []string{"a-7", "sha256:d", "refused", "recipe_unsupported", "text", "logs/x", "{}", "last"},
		[]string{e.GetAttempt(), e.GetDigest(), e.GetEnding(), e.GetRefusal(), e.GetPlatformText(), e.GetLogLocation(), e.GetResultBlock(), e.GetLastLines()})
	assert.True(t, e.GetJobSucceeded())
	assert.Equal(t, "s3://acme-logs/continuo-logs/job-1/a-7/dbt-job.log", e.GetCustomerLog())
	assert.True(t, e.GetCustomerLogComplete())
	assert.Equal(t, []uint64{7, 7}, []uint64{e.GetIntent(), e.GetDoneUpTo()})
	require.Len(t, e.GetContainers(), 1)
	c := e.GetContainers()[0]
	assert.Equal(t, []any{"dbt-job", true, true, int32(3), "Error", "m", at, at, `{"op": "dependents_check"}`},
		[]any{c.GetName(), c.GetInit(), c.GetTerminated(), c.GetExitCode(), c.GetReason(), c.GetMessage(), c.GetStartedAt().AsTime(),
			c.GetFinishedAt().AsTime(), c.GetResultBlock()})
	require.Len(t, e.GetOutput(), 1)
	assert.Equal(t, uint64(9), e.GetOutput()[0].GetBytes())

	big := strings.Repeat("x", workerprotocol.FileChunkBytes+3)
	location, refused, err := stream.Deliver(t.Context(), "a-7", workerprotocol.FileKindLog, "", strings.NewReader(big), nil)
	require.NoError(t, err)
	assert.Empty(t, refused)
	assert.Equal(t, "files/a-7/"+strconv.Itoa(len(big)), location)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Len(t, f.delivered, 2, "two chunks")
	assert.Equal(t, "log", f.delivered[0].GetKind())
	assert.Empty(t, f.delivered[1].GetAttempt(), "only the first chunk names the attempt")
	f.delivered = nil
	f.mu.Unlock()

	refused, err = stream.AnswerRead(t.Context(), "a-5", "r-1", strings.NewReader("the whole log"), "")
	require.NoError(t, err)
	assert.Empty(t, refused)
	refused, err = stream.AnswerRead(t.Context(), "a-5", "r-2", strings.NewReader("ignored"), "the customer's bucket holds no log")
	require.NoError(t, err)
	assert.Empty(t, refused)
	f.mu.Lock()
	require.Len(t, f.delivered, 2, "one chunk for each answer")
	assert.Equal(t, []string{"read_log", "a-5", "r-1", "the whole log", ""},
		[]string{f.delivered[0].GetKind(), f.delivered[0].GetAttempt(), f.delivered[0].GetFile(), string(f.delivered[0].GetData()), f.delivered[0].GetProblem()})
	assert.Equal(t, []string{"read_log", "r-2", "", "the customer's bucket holds no log"},
		[]string{f.delivered[1].GetKind(), f.delivered[1].GetFile(), string(f.delivered[1].GetData()), f.delivered[1].GetProblem()})
}

// A Stop and a Claim reach the worker with their attempt, a Claim with the
// Job the worker may adopt for it, and a StopRun with its run and the
// attempts it names; one that names no attempt, or no run, is read as an
// intent that asks for nothing this worker knows.
func TestStopStopRunAndClaimIntentsCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	intent := func(number uint64, kind any) *workerv1.ToWorker {
		in := &workerv1.Intent{Number: number, Epoch: 3}
		switch k := kind.(type) {
		case *workerv1.Stop:
			in.Kind = &workerv1.Intent_Stop{Stop: k}
		case *workerv1.Claim:
			in.Kind = &workerv1.Intent_Claim{Claim: k}
		case *workerv1.StopRun:
			in.Kind = &workerv1.Intent_StopRun{StopRun: k}
		}
		return &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Intent{Intent: in}}
	}
	f.afterWelcome = []*workerv1.ToWorker{
		intent(8, &workerv1.Stop{Attempt: "a-8"}),
		intent(9, &workerv1.Claim{Attempt: "a-9", AdoptableJob: &workerv1.AdoptableJob{Name: "dbt-orders-1a2b",
			Labels: map[string]string{"app": "dbt-job", "task-id": "t-9", "attempt": "0"}}}),
		intent(10, &workerv1.Stop{}),
		intent(11, &workerv1.Claim{}),
		intent(12, &workerv1.StopRun{Run: "r-1", Attempts: []string{"a-12", "a-13"}}),
		intent(13, &workerv1.StopRun{Run: "r-2"}),
		intent(14, &workerv1.StopRun{Attempts: []string{"a-14"}}),
	}
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	var got []protocol.Intent
	for range 7 {
		in, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, in.Intent)
		got = append(got, *in.Intent)
	}
	assert.Equal(t, []protocol.Intent{
		{Number: 8, Epoch: 3, Stop: &protocol.Stop{Attempt: "a-8"}},
		{Number: 9, Epoch: 3, Claim: &protocol.Claim{Attempt: "a-9", Adoptable: protocol.AdoptableJob{Name: "dbt-orders-1a2b",
			Labels: map[string]string{"app": "dbt-job", "task-id": "t-9", "attempt": "0"}}}},
		{Number: 10, Epoch: 3},
		{Number: 11, Epoch: 3},
		{Number: 12, Epoch: 3, StopRun: &protocol.StopRun{Run: "r-1", Attempts: []string{"a-12", "a-13"}}},
		{Number: 13, Epoch: 3, StopRun: &protocol.StopRun{Run: "r-2"}},
		{Number: 14, Epoch: 3},
	}, got)
}

// The worker's snapshot crosses as one Progress with the snapshot mark for
// each attempt it holds, then SnapshotDone.
func TestASnapshotCrossesTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	require.NoError(t, stream.Send(protocol.Outgoing{Progress: &protocol.Progress{Attempt: "a-1", AcceptedIntent: 4, Snapshot: true}}))
	require.NoError(t, stream.Send(protocol.Outgoing{Progress: &protocol.Progress{Attempt: "a-2", AcceptedIntent: 5}}))
	require.NoError(t, stream.Send(protocol.Outgoing{SnapshotDone: &protocol.SnapshotDone{}}))
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.progress) == 2 && f.snapshotEnds == 1
	}, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.True(t, f.progress[0].GetSnapshot(), "the snapshot's progress carries the mark")
	assert.False(t, f.progress[1].GetSnapshot(), "any other progress does not")
	assert.Nil(t, f.progress[0].GetTelemetry().GetJobCreatedAt(), "a moment the worker does not know is unset")
	assert.Nil(t, f.progress[0].GetTelemetry().GetPodHasMachineAt())
}

// An input crosses as its header, then its bytes in chunks; an input the
// store does not hold is absent, and one whose copy is current is unchanged.
// An output crosses with its recipe id, and a Run's recipe names its files.
func TestFilesCrossTheCarrierBothWays(t *testing.T) {
	f := startFakeEC(t)
	big := strings.Repeat("p", 2*workerprotocol.FileChunkBytes+5)
	f.fetchable = map[string][]byte{"parse-cache": []byte(big)}
	stream, _ := openStream(t, f)

	got, err := stream.Fetch(t.Context(), "a-1", "parse-cache", "")
	require.NoError(t, err)
	assert.Equal(t, "v1", got.Version)
	assert.Equal(t, "stamp-of-parse-cache", got.Stamp, "the stamp kept beside the file")
	assert.Equal(t, uint64(len(big)), got.Size)
	data, err := io.ReadAll(got.Body)
	require.NoError(t, err)
	require.NoError(t, got.Body.Close())
	assert.Equal(t, big, string(data))

	got, err = stream.Fetch(t.Context(), "a-1", "parse-cache", "v1")
	require.NoError(t, err)
	assert.True(t, got.Unchanged)
	assert.Equal(t, "stamp-of-parse-cache", got.Stamp, "an unchanged file's stamp comes with the answer")
	assert.Nil(t, got.Body)
	got, err = stream.Fetch(t.Context(), "a-1", "overlay", "")
	require.NoError(t, err)
	assert.True(t, got.Absent)

	stamps := []stamp.Made{{Member: "model.a.sql", Stamp: "s-a"}, {Member: "model.b.sql", Stamp: "s-b"}}
	location, refused, err := stream.Deliver(t.Context(), "a-1", workerprotocol.FileKindOutput, "manifest", strings.NewReader("{}"), stamps)
	require.NoError(t, err)
	assert.Empty(t, refused)
	assert.Equal(t, "files/a-1/2", location)
	f.mu.Lock()
	first := f.delivered[0]
	f.mu.Unlock()
	assert.Equal(t, []string{"a-1", "output", "manifest"}, []string{first.GetAttempt(), first.GetKind(), first.GetFile()})
	require.Len(t, first.GetStamps(), 2, "the first chunk carries the stamps")
	assert.Equal(t, []string{"model.a.sql", "s-a", "model.b.sql", "s-b"}, []string{first.GetStamps()[0].GetMember(),
		first.GetStamps()[0].GetStamp(), first.GetStamps()[1].GetMember(), first.GetStamps()[1].GetStamp()})

	empty, _, err := stream.Deliver(t.Context(), "a-2", workerprotocol.FileKindOutput, "empty", strings.NewReader(""), []stamp.Made{{Stamp: "s"}})
	require.NoError(t, err)
	assert.Equal(t, "files/a-2/0", empty, "an empty file crosses as one chunk that names it")
}

// A Stop sent while a 50 MB file moves on the same connection, which the
// worker reads slowly, arrives in under two seconds: each call has its own
// flow control, so the file never holds the control stream back.
func TestAStopArrivesInUnderTwoSecondsDuringA50MBTransfer(t *testing.T) {
	f := startFakeEC(t)
	f.fetchable = map[string][]byte{"parse-cache": make([]byte, 50<<20)}
	f.push = make(chan *workerv1.ToWorker, 1)
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	got, err := stream.Fetch(t.Context(), "a-1", "parse-cache", "")
	require.NoError(t, err)
	read := make(chan int64, 1)
	go func() {
		// A slow pod: 64 KiB every 10 ms, far below what the fake sends.
		var n int64
		buf := make([]byte, 64<<10)
		for {
			m, err := got.Body.Read(buf)
			n += int64(m)
			if err != nil {
				read <- n
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	time.Sleep(500 * time.Millisecond) // the transfer is under way and its windows are full

	sent := time.Now()
	f.push <- &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{
		Number: 9, Epoch: 3, Kind: &workerv1.Intent_Stop{Stop: &workerv1.Stop{Attempt: "a-1"}}}}}
	in, err := stream.Recv()
	require.NoError(t, err)
	arrived := time.Since(sent)
	require.NotNil(t, in.Intent)
	assert.Equal(t, &protocol.Stop{Attempt: "a-1"}, in.Intent.Stop)
	assert.Less(t, arrived, 2*time.Second, "the Stop arrived %s after it was sent", arrived)

	require.NoError(t, got.Body.Close())
	select {
	case n := <-read:
		assert.Less(t, n, int64(50<<20), "the file was still moving when the Stop arrived")
	case <-time.After(5 * time.Second):
		t.Fatal("closing the body did not end the transfer")
	}
}

// A Run's recipe files reach the worker with their id, scratch folder,
// name, whether they are optional and their cache key.
func TestARunsFilesCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	f.afterWelcome = []*workerv1.ToWorker{{Protocol: 1, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{Number: 7, Epoch: 3,
		Kind: &workerv1.Intent_Run{Run: &workerv1.Run{Attempt: "a-7", StartBy: timestamppb.Now(), Recipe: &workerv1.Recipe{Version: 1,
			Job:     &workerv1.RecipeJob{Name: "job-1", Kind: "task"},
			Inputs:  []*workerv1.RecipeFile{{Id: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true, CacheKey: "parse-cache/sales/v1"}},
			Outputs: []*workerv1.RecipeFile{{Id: "manifest", Scratch: "out", Name: "manifest.json"}},
		}}}}}}}
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)
	in, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, in.Intent)
	require.NotNil(t, in.Intent.Run)
	assert.Nil(t, in.Intent.Run.TaskAttempt, "a Run that names no attempt of a task, such as a schema Job's")
	r := in.Intent.Run.Recipe
	assert.Equal(t, []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true, CacheKey: "parse-cache/sales/v1"}}, r.Inputs)
	assert.Equal(t, []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json"}}, r.Outputs)
}

// An archive with more stamps than one message holds is delivered whole: its
// stamps cross first, in chunks that each stay within the message limit and
// carry no data, the first of them naming the file, then its bytes, so every
// member's stamp reaches execution-controller before any member does.
func TestAnArchiveWithMoreStampsThanOneMessageHoldsIsDelivered(t *testing.T) {
	f := startFakeEC(t)
	stream, _ := openStream(t, f)
	var stamps []stamp.Made
	for i := range 40000 {
		stamps = append(stamps, stamp.Made{Member: fmt.Sprintf("model.analytics.a_rather_long_model_name_%06d.sql", i), Stamp: strings.Repeat("f", 64)})
	}
	body := strings.Repeat("t", 2*workerprotocol.FileChunkBytes+3)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	location, refused, err := stream.Deliver(ctx, "a-1", workerprotocol.FileKindOutput, "compiled-code", strings.NewReader(body), stamps)
	require.NoError(t, err)
	assert.Empty(t, refused)
	assert.Equal(t, fmt.Sprintf("files/a-1/%d", len(body)), location)

	f.mu.Lock()
	defer f.mu.Unlock()
	first := f.delivered[0]
	assert.Equal(t, []string{"a-1", "output", "compiled-code"}, []string{first.GetAttempt(), first.GetKind(), first.GetFile()})
	var got []stamp.Made
	dataSeen := false
	for i, c := range f.delivered {
		assert.LessOrEqual(t, proto.Size(c), workerprotocol.MaxMessageBytes, "chunk %d", i)
		if len(c.GetStamps()) > 0 {
			assert.False(t, dataSeen, "chunk %d carries stamps after data", i)
			assert.Empty(t, c.GetData(), "chunk %d carries stamps and data", i)
		}
		dataSeen = dataSeen || len(c.GetData()) > 0
		for _, s := range c.GetStamps() {
			got = append(got, stamp.Made{Member: s.GetMember(), Stamp: s.GetStamp()})
		}
	}
	assert.Equal(t, stamps, got, "every stamp, in order")
}
