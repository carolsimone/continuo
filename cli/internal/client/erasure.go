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

// ErasureTarget says what one failed-log erasure names: a whole tenant, named
// attempts or named failure precedents.
type ErasureTarget string

const (
	EraseTenant     ErasureTarget = "tenant"
	EraseAttempts   ErasureTarget = "attempts"
	ErasePrecedents ErasureTarget = "precedents"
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

// ErasureRequest is one call of a component's FailedLogErasure service.
// Target picks the RPC: TenantID is read for EraseTenant, Attempts for
// EraseAttempts and Precedents for ErasePrecedents.
type ErasureRequest struct {
	Target     ErasureTarget
	TenantID   string
	Attempts   []AttemptRef
	Precedents []PrecedentRef
	Reason     string
	DryRun     bool
}

// ErasureCounts is what one call erased, or with DryRun would erase.
type ErasureCounts struct {
	FailedLogCopies int64
	FailureMessages int64
	FailureLines    int64
}

// ErasureClient calls one component's FailedLogErasure service.
type ErasureClient interface {
	// Erase sends req, with actor as the x-continuo-user-id the component logs
	// (an empty actor sends none). A target the component does not serve
	// fails without a call.
	Erase(ctx context.Context, req ErasureRequest, actor string) (ErasureCounts, error)
	Close() error
}

// erasureResult is the ErasureResult message every component's stubs generate.
type erasureResult interface {
	GetFailedLogCopies() int64
	GetFailureMessages() int64
	GetFailureLines() int64
}

// erasureCall sends one RPC of a component's FailedLogErasure service.
type erasureCall func(ctx context.Context, req ErasureRequest) (erasureResult, error)

type erasureGRPCClient struct {
	conn      *grpc.ClientConn
	component string
	calls     map[ErasureTarget]erasureCall
}

func (c *erasureGRPCClient) Erase(ctx context.Context, req ErasureRequest, actor string) (ErasureCounts, error) {
	call, ok := c.calls[req.Target]
	if !ok {
		return ErasureCounts{}, fmt.Errorf("%s does not erase by %s", c.component, req.Target)
	}
	res, err := call(withActor(ctx, actor), req)
	if err != nil {
		return ErasureCounts{}, err
	}
	return ErasureCounts{
		FailedLogCopies: res.GetFailedLogCopies(),
		FailureMessages: res.GetFailureMessages(),
		FailureLines:    res.GetFailureLines(),
	}, nil
}

func (c *erasureGRPCClient) Close() error { return c.conn.Close() }

func dialErasure(endpoint string) (*grpc.ClientConn, error) {
	return grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(maintenanceInterceptor))
}

// NewExecutionErasureClient dials execution-controller's internal port, which
// serves execution.v1.FailedLogErasure: a tenant, attempts and precedents.
func NewExecutionErasureClient(_ context.Context, endpoint string) (ErasureClient, error) {
	conn, err := dialErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := executionv1.NewFailedLogErasureClient(conn)
	return &erasureGRPCClient{conn: conn, component: "execution-controller", calls: map[ErasureTarget]erasureCall{
		EraseTenant: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			return api.EraseTenant(ctx, &executionv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		EraseAttempts: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*executionv1.AttemptRef, 0, len(r.Attempts))
			for _, a := range r.Attempts {
				refs = append(refs, &executionv1.AttemptRef{TaskId: a.TaskID, Attempt: a.Attempt})
			}
			return api.EraseAttempts(ctx, &executionv1.EraseAttemptsRequest{Attempts: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*executionv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &executionv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &executionv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewCatalogErasureClient dials catalog, which serves
// catalog.v1.FailedLogErasure: a tenant and precedents.
func NewCatalogErasureClient(_ context.Context, endpoint string) (ErasureClient, error) {
	conn, err := dialErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := catalogv1.NewFailedLogErasureClient(conn)
	return &erasureGRPCClient{conn: conn, component: "catalog", calls: map[ErasureTarget]erasureCall{
		EraseTenant: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			return api.EraseTenant(ctx, &catalogv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*catalogv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &catalogv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &catalogv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewReleaseErasureClient dials release-controller, which serves
// release.v1.FailedLogErasure: a tenant and precedents.
func NewReleaseErasureClient(_ context.Context, endpoint string) (ErasureClient, error) {
	conn, err := dialErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := releasev1.NewFailedLogErasureClient(conn)
	return &erasureGRPCClient{conn: conn, component: "release-controller", calls: map[ErasureTarget]erasureCall{
		EraseTenant: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			return api.EraseTenant(ctx, &releasev1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*releasev1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &releasev1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &releasev1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewRemediationErasureClient dials agent-remediation, which serves
// remediation.v1.FailedLogErasure: a tenant and precedents.
func NewRemediationErasureClient(_ context.Context, endpoint string) (ErasureClient, error) {
	conn, err := dialErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := remediationv1.NewFailedLogErasureClient(conn)
	return &erasureGRPCClient{conn: conn, component: "agent-remediation", calls: map[ErasureTarget]erasureCall{
		EraseTenant: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			return api.EraseTenant(ctx, &remediationv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		ErasePrecedents: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*remediationv1.PrecedentRef, 0, len(r.Precedents))
			for _, p := range r.Precedents {
				refs = append(refs, &remediationv1.PrecedentRef{ReleaseId: p.ReleaseID, NodeId: p.NodeID})
			}
			return api.ErasePrecedents(ctx, &remediationv1.ErasePrecedentsRequest{Precedents: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}

// NewRunErasureClient dials run-controller, which serves
// run.v1.FailedLogErasure: a tenant and attempts.
func NewRunErasureClient(_ context.Context, endpoint string) (ErasureClient, error) {
	conn, err := dialErasure(endpoint)
	if err != nil {
		return nil, err
	}
	api := runv1.NewFailedLogErasureClient(conn)
	return &erasureGRPCClient{conn: conn, component: "run-controller", calls: map[ErasureTarget]erasureCall{
		EraseTenant: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			return api.EraseTenant(ctx, &runv1.EraseTenantRequest{TenantId: r.TenantID, Reason: r.Reason, DryRun: r.DryRun})
		},
		EraseAttempts: func(ctx context.Context, r ErasureRequest) (erasureResult, error) {
			refs := make([]*runv1.AttemptRef, 0, len(r.Attempts))
			for _, a := range r.Attempts {
				refs = append(refs, &runv1.AttemptRef{TaskId: a.TaskID, Attempt: a.Attempt})
			}
			return api.EraseAttempts(ctx, &runv1.EraseAttemptsRequest{Attempts: refs, Reason: r.Reason, DryRun: r.DryRun})
		},
	}}, nil
}
