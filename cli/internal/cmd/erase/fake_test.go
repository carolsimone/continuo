package erase

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	catalogv1 "github.com/carolsimone/continuo/cli/proto/catalog/v1"
	executionv1 "github.com/carolsimone/continuo/cli/proto/execution/v1"
	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	remediationv1 "github.com/carolsimone/continuo/cli/proto/remediation/v1"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// journal is the calls every fake component was asked, in the order they
// arrived, shared by the five fakes of one test: "<component> <rpc> dry" for a
// dry run, "<component> <rpc> erase" for a real call.
type journal struct {
	mu    sync.Mutex
	calls []string
}

func (j *journal) add(call string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.calls = append(j.calls, call)
}

func (j *journal) list() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]string(nil), j.calls...)
}

// request is what one call to a fake named, in the client's own types.
type request struct {
	tenantID   string
	attempts   []string
	precedents []string
	reason     string
	actor      string
}

// fakeComponent is one component's failed-log erasure in memory: the failure
// text it still holds, which a real call erases and a dry run only counts.
// It is served over real gRPC by the per-service adapters below. Its real
// adapters are the five components' servers, which need their databases and
// object storage, so no contract test runs it against them; their own suites
// test what they erase.
type fakeComponent struct {
	name string
	j    *journal

	mu   sync.Mutex
	held countsJSON
	// refuse answers every call, dry or real; refuseReal only a real call.
	refuse, refuseReal error
	last               request
}

func (f *fakeComponent) erase(ctx context.Context, rpc string, dryRun bool, req request) (countsJSON, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("x-continuo-user-id"); len(v) > 0 {
			req.actor = v[0]
		}
	}
	phase := "erase"
	if dryRun {
		phase = "dry"
	}
	f.j.add(f.name + " " + rpc + " " + phase)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.last = req
	if f.refuse != nil {
		return countsJSON{}, f.refuse
	}
	if !dryRun && f.refuseReal != nil {
		return countsJSON{}, f.refuseReal
	}
	c := f.held
	if !dryRun {
		f.held = countsJSON{}
	}
	return c, nil
}

// holds returns the failure text the fake still holds.
func (f *fakeComponent) holds() countsJSON {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held
}

func (f *fakeComponent) lastRequest() request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last
}

func (f *fakeComponent) set(fn func(f *fakeComponent)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

type execFake struct {
	executionv1.UnimplementedFailedLogErasureServer
	f *fakeComponent
}

func (s execFake) EraseTenant(ctx context.Context, r *executionv1.EraseTenantRequest) (*executionv1.FailedLogErasureResult, error) {
	c, err := s.f.erase(ctx, "EraseTenant", r.GetDryRun(), request{tenantID: r.GetTenantId(), reason: r.GetReason()})
	return &executionv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s execFake) EraseAttempts(ctx context.Context, r *executionv1.EraseAttemptsRequest) (*executionv1.FailedLogErasureResult, error) {
	var refs []string
	for _, a := range r.GetAttempts() {
		refs = append(refs, a.GetTaskId()+"#"+itoa(a.GetAttempt()))
	}
	c, err := s.f.erase(ctx, "EraseAttempts", r.GetDryRun(), request{attempts: refs, reason: r.GetReason()})
	return &executionv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s execFake) ErasePrecedents(ctx context.Context, r *executionv1.ErasePrecedentsRequest) (*executionv1.FailedLogErasureResult, error) {
	var refs []string
	for _, p := range r.GetPrecedents() {
		refs = append(refs, p.GetReleaseId()+"#"+p.GetNodeId())
	}
	c, err := s.f.erase(ctx, "ErasePrecedents", r.GetDryRun(), request{precedents: refs, reason: r.GetReason()})
	return &executionv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

type catalogFake struct {
	catalogv1.UnimplementedFailedLogErasureServer
	f *fakeComponent
}

func (s catalogFake) EraseTenant(ctx context.Context, r *catalogv1.EraseTenantRequest) (*catalogv1.FailedLogErasureResult, error) {
	c, err := s.f.erase(ctx, "EraseTenant", r.GetDryRun(), request{tenantID: r.GetTenantId(), reason: r.GetReason()})
	return &catalogv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s catalogFake) ErasePrecedents(ctx context.Context, r *catalogv1.ErasePrecedentsRequest) (*catalogv1.FailedLogErasureResult, error) {
	var refs []string
	for _, p := range r.GetPrecedents() {
		refs = append(refs, p.GetReleaseId()+"#"+p.GetNodeId())
	}
	c, err := s.f.erase(ctx, "ErasePrecedents", r.GetDryRun(), request{precedents: refs, reason: r.GetReason()})
	return &catalogv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

type releaseFake struct {
	releasev1.UnimplementedFailedLogErasureServer
	f *fakeComponent
}

func (s releaseFake) EraseTenant(ctx context.Context, r *releasev1.EraseTenantRequest) (*releasev1.FailedLogErasureResult, error) {
	c, err := s.f.erase(ctx, "EraseTenant", r.GetDryRun(), request{tenantID: r.GetTenantId(), reason: r.GetReason()})
	return &releasev1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s releaseFake) ErasePrecedents(ctx context.Context, r *releasev1.ErasePrecedentsRequest) (*releasev1.FailedLogErasureResult, error) {
	var refs []string
	for _, p := range r.GetPrecedents() {
		refs = append(refs, p.GetReleaseId()+"#"+p.GetNodeId())
	}
	c, err := s.f.erase(ctx, "ErasePrecedents", r.GetDryRun(), request{precedents: refs, reason: r.GetReason()})
	return &releasev1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

type remediationFake struct {
	remediationv1.UnimplementedFailedLogErasureServer
	f *fakeComponent
}

func (s remediationFake) EraseTenant(ctx context.Context, r *remediationv1.EraseTenantRequest) (*remediationv1.FailedLogErasureResult, error) {
	c, err := s.f.erase(ctx, "EraseTenant", r.GetDryRun(), request{tenantID: r.GetTenantId(), reason: r.GetReason()})
	return &remediationv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s remediationFake) ErasePrecedents(ctx context.Context, r *remediationv1.ErasePrecedentsRequest) (*remediationv1.FailedLogErasureResult, error) {
	var refs []string
	for _, p := range r.GetPrecedents() {
		refs = append(refs, p.GetReleaseId()+"#"+p.GetNodeId())
	}
	c, err := s.f.erase(ctx, "ErasePrecedents", r.GetDryRun(), request{precedents: refs, reason: r.GetReason()})
	return &remediationv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

type runFake struct {
	runv1.UnimplementedFailedLogErasureServer
	f *fakeComponent
}

func (s runFake) EraseTenant(ctx context.Context, r *runv1.EraseTenantRequest) (*runv1.FailedLogErasureResult, error) {
	c, err := s.f.erase(ctx, "EraseTenant", r.GetDryRun(), request{tenantID: r.GetTenantId(), reason: r.GetReason()})
	return &runv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func (s runFake) EraseAttempts(ctx context.Context, r *runv1.EraseAttemptsRequest) (*runv1.FailedLogErasureResult, error) {
	var refs []string
	for _, a := range r.GetAttempts() {
		refs = append(refs, a.GetTaskId()+"#"+itoa(a.GetAttempt()))
	}
	c, err := s.f.erase(ctx, "EraseAttempts", r.GetDryRun(), request{attempts: refs, reason: r.GetReason()})
	return &runv1.FailedLogErasureResult{FailedLogCopies: c.FailedLogCopies, FailureMessages: c.FailureMessages, FailureLines: c.FailureLines}, err
}

func itoa(n int32) string { return strconv.Itoa(int(n)) }

// stack is the five fake components of one test, each served on its own
// local port, and the config that points the CLI at them.
type stack struct {
	cfg   *config.Config
	j     *journal
	comps map[string]*fakeComponent
}

// heldAtStart is the failure text each fake holds when a test starts.
var heldAtStart = map[string]countsJSON{
	"execution-controller": {FailedLogCopies: 2, FailureMessages: 2},
	"catalog":              {FailureLines: 3},
	"release-controller":   {FailureMessages: 1, FailureLines: 1},
	"agent-remediation":    {FailureLines: 1},
	"run-controller":       {FailureMessages: 2},
}

func newStack(t *testing.T) *stack {
	t.Helper()
	s := &stack{j: &journal{}, comps: map[string]*fakeComponent{}, cfg: &config.Config{Timeout: 2 * time.Second, Actor: "alice"}}
	for name, held := range heldAtStart {
		s.comps[name] = &fakeComponent{name: name, j: s.j, held: held}
	}
	serve := func(register func(*grpc.Server)) string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		srv := grpc.NewServer()
		register(srv)
		go func() { _ = srv.Serve(l) }()
		t.Cleanup(srv.Stop)
		return l.Addr().String()
	}
	s.cfg.ExecutionControllerEndpoint = serve(func(g *grpc.Server) {
		executionv1.RegisterFailedLogErasureServer(g, execFake{f: s.comps["execution-controller"]})
	})
	s.cfg.CatalogEndpoint = serve(func(g *grpc.Server) {
		catalogv1.RegisterFailedLogErasureServer(g, catalogFake{f: s.comps["catalog"]})
	})
	s.cfg.ReleaseControllerEndpoint = serve(func(g *grpc.Server) {
		releasev1.RegisterFailedLogErasureServer(g, releaseFake{f: s.comps["release-controller"]})
	})
	s.cfg.AgentRemediationEndpoint = serve(func(g *grpc.Server) {
		remediationv1.RegisterFailedLogErasureServer(g, remediationFake{f: s.comps["agent-remediation"]})
	})
	s.cfg.RunControllerEndpoint = serve(func(g *grpc.Server) {
		runv1.RegisterFailedLogErasureServer(g, runFake{f: s.comps["run-controller"]})
	})
	return s
}

// holdings returns what every fake still holds, by component.
func (s *stack) holdings() map[string]countsJSON {
	out := map[string]countsJSON{}
	for name, c := range s.comps {
		out[name] = c.holds()
	}
	return out
}

// erased returns heldAtStart with the named components emptied.
func erased(names ...string) map[string]countsJSON {
	out := map[string]countsJSON{}
	for name, held := range heldAtStart {
		out[name] = held
	}
	for _, name := range names {
		out[name] = countsJSON{}
	}
	return out
}

// exec runs `erase <args>` against the stack and returns stdout, stderr and
// the exit code.
func (s *stack) exec(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	var out, errb bytes.Buffer
	cmd := NewCommand(s.cfg, &out, &errb)
	cmd.SetArgs(args)
	cmd.SetOut(&out)
	cmd.SetErr(&errb)
	err := cmd.Execute()
	exit := 0
	var cliErr output.CLIError
	if errors.As(err, &cliErr) {
		exit = cliErr.ExitCode()
	} else if err != nil {
		exit = 1
	}
	return out.String(), errb.String(), exit
}
