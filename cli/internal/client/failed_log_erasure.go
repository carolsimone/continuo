package client

import (
	"context"
	"fmt"

	catalogv1 "github.com/carolsimone/continuo/cli/proto/catalog/v1"
	executionv1 "github.com/carolsimone/continuo/cli/proto/execution/v1"
	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	remediationv1 "github.com/carolsimone/continuo/cli/proto/remediation/v1"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// FailedLogErasureTarget says what one failed-log erasure names: a whole tenant, named
// attempts or named failure precedents.
type FailedLogErasureTarget string

const (
	EraseTenant     FailedLogErasureTarget = "tenant"
	EraseAttempts   FailedLogErasureTarget = "attempts"
	ErasePrecedents FailedLogErasureTarget = "precedents"
)

// AttemptRef names one attempt: the task it is a try at, and its number.
type AttemptRef struct {
	TaskID  string
	Attempt int32
}

// PrecedentRef names one failure precedent: the rejected release and the node
// that failed in it.
type PrecedentRef struct {
	ReleaseID string
	NodeID    string
}

// FailedLogErasureRequest is one call of a component's FailedLogErasure service.
// Target picks the RPC: TenantID is read for EraseTenant, Attempts for
// EraseAttempts and Precedents for ErasePrecedents.
type FailedLogErasureRequest struct {
	Target     FailedLogErasureTarget
	TenantID   string
	Attempts   []AttemptRef
	Precedents []PrecedentRef
	Reason     string
	DryRun     bool
}

// FailedLogErasureCounts is what one call erased, or with DryRun would erase.
type FailedLogErasureCounts struct {
	FailedLogCopies int64
	FailureMessages int64
	FailureLines    int64
}

// FailedLogErasureClient calls one component's FailedLogErasure service.
type FailedLogErasureClient interface {
	// Erase sends req, with actor as the x-continuo-user-id the component logs
	// (an empty actor sends none). A target the component does not serve
	// fails without a call.
	Erase(ctx context.Context, req FailedLogErasureRequest, actor string) (FailedLogErasureCounts, error)
	Close() error
}

// failedLogErasureResult is the FailedLogErasureResult message every component's stubs generate.
type failedLogErasureResult interface {
	GetFailedLogCopies() int64
	GetFailureMessages() int64
	GetFailureLines() int64
}

// failedLogErasureCall sends one RPC of a component's FailedLogErasure service.
type failedLogErasureCall func(ctx context.Context, req FailedLogErasureRequest) (failedLogErasureResult, error)

type failedLogErasureGRPCClient struct {
	conn      *grpc.ClientConn
	component string
	calls     map[FailedLogErasureTarget]failedLogErasureCall
}

func (c *failedLogErasureGRPCClient) Erase(ctx context.Context, req FailedLogErasureRequest, actor string) (FailedLogErasureCounts, error) {
	call, ok := c.calls[req.Target]
	if !ok {
		return FailedLogErasureCounts{}, fmt.Errorf("%s does not erase by %s", c.component, req.Target)
	}
	res, err := call(withActor(ctx, actor), req)
	if err != nil {
		return FailedLogErasureCounts{}, err
	}
	return FailedLogErasureCounts{
		FailedLogCopies: res.GetFailedLogCopies(),
		FailureMessages: res.GetFailureMessages(),
		FailureLines:    res.GetFailureLines(),
	}, nil
}

func (c *failedLogErasureGRPCClient) Close() error { return c.conn.Close() }

func dialFailedLogErasure(endpoint string) (*grpc.ClientConn, error) {
	return grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(maintenanceInterceptor))
}

// NewExecutionFailedLogErasureClient dials execution-controller's internal port, which
// serves execution.v1.FailedLogErasure: a tenant, attempts and precedents.
func NewExecutionFailedLogErasureClient(_ context.Context, endpoint string) (FailedLogErasureClient, error) {
	conn, err := dialFailedLogErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := executionv1.NewFailedLogErasureClient(conn)
	return &failedLogErasureGRPCClient{conn: conn, component: "execution-controller", calls: map[FailedLogErasureTarget]failedLogErasureCall{
		EraseTenant: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			return api.EraseTenant(ctx, &executionv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		EraseAttempts: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*executionv1.AttemptRef, 0, len(r.Attempts))
			for _, a := range r.Attempts {
				refs = append(refs, &executionv1.AttemptRef{TaskId: a.TaskID, Attempt: a.Attempt})
			}
			return api.EraseAttempts(ctx, &executionv1.EraseAttemptsRequest{Attempts: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*executionv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &executionv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &executionv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewCatalogFailedLogErasureClient dials catalog, which serves
// catalog.v1.FailedLogErasure: a tenant and precedents.
func NewCatalogFailedLogErasureClient(_ context.Context, endpoint string) (FailedLogErasureClient, error) {
	conn, err := dialFailedLogErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := catalogv1.NewFailedLogErasureClient(conn)
	return &failedLogErasureGRPCClient{conn: conn, component: "catalog", calls: map[FailedLogErasureTarget]failedLogErasureCall{
		EraseTenant: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			return api.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*catalogv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &catalogv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewReleaseFailedLogErasureClient dials release-controller, which serves
// release.v1.FailedLogErasure: a tenant and precedents.
func NewReleaseFailedLogErasureClient(_ context.Context, endpoint string) (FailedLogErasureClient, error) {
	conn, err := dialFailedLogErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := releasev1.NewFailedLogErasureClient(conn)
	return &failedLogErasureGRPCClient{conn: conn, component: "release-controller", calls: map[FailedLogErasureTarget]failedLogErasureCall{
		EraseTenant: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			return api.EraseTenant(ctx, &releasev1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*releasev1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &releasev1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &releasev1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewRemediationFailedLogErasureClient dials agent-remediation, which serves
// remediation.v1.FailedLogErasure: a tenant and precedents.
func NewRemediationFailedLogErasureClient(_ context.Context, endpoint string) (FailedLogErasureClient, error) {
	conn, err := dialFailedLogErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := remediationv1.NewFailedLogErasureClient(conn)
	return &failedLogErasureGRPCClient{conn: conn, component: "agent-remediation", calls: map[FailedLogErasureTarget]failedLogErasureCall{
		EraseTenant: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			return api.EraseTenant(ctx, &remediationv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*remediationv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &remediationv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &remediationv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewRunFailedLogErasureClient dials run-controller, which serves
// run.v1.FailedLogErasure: a tenant and attempts.
func NewRunFailedLogErasureClient(_ context.Context, endpoint string) (FailedLogErasureClient, error) {
	conn, err := dialFailedLogErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := runv1.NewFailedLogErasureClient(conn)
	return &failedLogErasureGRPCClient{conn: conn, component: "run-controller", calls: map[FailedLogErasureTarget]failedLogErasureCall{
		EraseTenant: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			return api.EraseTenant(ctx, &runv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		EraseAttempts: func(ctx context.Context, r FailedLogErasureRequest) (failedLogErasureResult, error) {
			refs := make([]*runv1.AttemptRef, 0, len(r.Attempts))
			for _, a := range r.Attempts {
				refs = append(refs, &runv1.AttemptRef{TaskId: a.TaskID, Attempt: a.Attempt})
			}
			return api.EraseAttempts(ctx, &runv1.EraseAttemptsRequest{Attempts: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}
