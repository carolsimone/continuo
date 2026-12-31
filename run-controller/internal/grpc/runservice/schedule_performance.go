package runservice

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// GetSchedulePerformance returns the node time and the length of each of the last times a
// schedule got to its end, split by system, and the medians of each node over them.
func (s *Server) GetSchedulePerformance(ctx context.Context, req *runv1.GetSchedulePerformanceRequest) (*runv1.GetSchedulePerformanceResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	if req.GetScheduleName() == "" {
		return nil, status.Error(codes.InvalidArgument, "schedule_name is required")
	}
	performance, err := s.reads.Times.Performance(ctx, tenantID, req.GetScheduleName(), int(req.GetRuns()))
	if err != nil {
		return nil, s.internalError("GetSchedulePerformance", err, "schedule", req.GetScheduleName())
	}
	resp := &runv1.GetSchedulePerformanceResponse{
		Runs:  make([]*runv1.TimedRun, 0, len(performance.Runs)),
		Nodes: make([]*runv1.NodeSystemMedians, 0, len(performance.Nodes)),
	}
	for _, r := range performance.Runs {
		timed := &runv1.TimedRun{
			Run: toProtoRunSummary(r.RunSummary), NodeTime: toProtoNodeTime(r.NodeTime), LengthMilliseconds: new(r.Length.Milliseconds()),
		}
		for _, earlier := range r.Earlier {
			timed.EarlierRuns = append(timed.EarlierRuns, toProtoRunSummary(earlier))
		}
		resp.Runs = append(resp.Runs, timed)
	}
	for _, n := range performance.Nodes {
		resp.Nodes = append(resp.Nodes, &runv1.NodeSystemMedians{
			ProjectName:             n.ProjectName,
			SchemaName:              n.SchemaName,
			TableName:               n.TableName,
			NodeType:                n.NodeType,
			Runs:                    num.ClampInt32(n.Runs),
			WholeMilliseconds:       toProtoMedian(n.Whole),
			ContinuoMilliseconds:    toProtoMedian(n.Continuo),
			KubernetesMilliseconds:  toProtoMedian(n.Kubernetes),
			RuntimeMilliseconds:     toProtoMedian(n.Runtime),
			WarehouseMilliseconds:   toProtoMedian(n.Warehouse),
			NoBreakdownMilliseconds: toProtoMedian(n.NoBreakdown),
		})
	}
	return resp, nil
}

// toProtoNodeTime renders a node time; nil stays unset.
func toProtoNodeTime(t *stages.Split) *runv1.NodeTime {
	if t == nil {
		return nil
	}
	return &runv1.NodeTime{
		WholeMilliseconds:       t.Whole.Milliseconds(),
		Continuo:                toProtoSystemTime(t.Continuo),
		Kubernetes:              toProtoSystemTime(t.Kubernetes),
		Runtime:                 toProtoSystemTime(t.Runtime),
		Warehouse:               toProtoSystemTime(t.Warehouse),
		NoBreakdownMilliseconds: millisecondsOrNil(t.NoBreakdown),
		UnknownMilliseconds:     t.Unknown.Milliseconds(),
		WholeIncomplete:         t.WholeIncomplete,
	}
}

func toProtoSystemTime(t stages.SystemTime) *runv1.SystemTime {
	return &runv1.SystemTime{Milliseconds: millisecondsOrNil(t.Length), Unknown: t.Unknown}
}

func millisecondsOrNil(d *time.Duration) *int64 {
	if d == nil {
		return nil
	}
	return new(d.Milliseconds())
}
