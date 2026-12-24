package runreads

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/ports"
)

// NodeCatalogEntry is one row of the node list with the task timeout the
// node's tasks get.
type NodeCatalogEntry struct {
	projection.NodeSummary
	// Timeout is the task timeout of the node: the one the live release
	// declares for it, else the install default.
	Timeout time.Duration
	// TimeoutDeclared is true when the live release declares the timeout.
	TimeoutDeclared bool
}

// NodeTask is one task of a node's history. Its Attempts are the task's attempts
// in attempt order, each with where its time went when the history was read.
type NodeTask struct {
	*projection.NodeRun
	Attempts []Attempt
}

// Nodes reads the history and node list of the nodes of the tenant each read is
// given.
type Nodes struct {
	nodes          repository.NodeReader
	outages        repository.ViewOutageReader
	defaultTimeout time.Duration
	clock          ports.Clock
}

// NewNodes returns a Nodes over nodes and the view outages in outages, which
// measures how long the attempts still going on have lasted on clock;
// defaultTimeout is the task timeout of a node whose live release declares
// none.
func NewNodes(nodes repository.NodeReader, outages repository.ViewOutageReader, defaultTimeout time.Duration, clock ports.Clock) *Nodes {
	return &Nodes{nodes: nodes, outages: outages, defaultTimeout: defaultTimeout, clock: clock}
}

// ViewOutage returns the open outage of tenantID's node that builds
// schemaName.tableName, a view a seed load left missing or stale; found is
// false when the node has none.
func (n *Nodes) ViewOutage(ctx context.Context, tenantID, schemaName, tableName string) (seeds.ViewOutage, bool, error) {
	return n.outages.Get(ctx, tenantID, topology.KeyOf(schemaName, tableName))
}

// ListNodeTasks returns the most recent tasks of a node of tenantID applying
// operation, newest run first, each with every attempt of it and where the time
// of each went. The repository caps limit, which counts tasks, at 50.
func (n *Nodes) ListNodeTasks(ctx context.Context, tenantID, projectName, schemaName, tableName string, operation model.Operation, limit int) ([]NodeTask, error) {
	stored, err := n.nodes.ListNodeTasks(ctx, tenantID, projectName, schemaName, tableName, operation, limit)
	if err != nil {
		return nil, err
	}
	now := n.clock.Now()
	out := make([]NodeTask, len(stored))
	for i, task := range stored {
		out[i] = NodeTask{NodeRun: task, Attempts: withStages(task.Attempts, now)}
	}
	return out, nil
}

// ListNodes returns one page of tenantID's node list, the nodes of its live
// release, and how many nodes match; dormantOnly keeps only dormant nodes. A
// limit below 1 becomes DefaultPageSize, one above MaxPageSize becomes
// MaxPageSize, and a negative offset becomes 0.
func (n *Nodes) ListNodes(ctx context.Context, tenantID, search, projectName string, operation model.Operation, dormantOnly bool, limit, offset int) ([]NodeCatalogEntry, int, error) {
	if limit < 1 {
		limit = DefaultPageSize
	}
	limit = min(limit, MaxPageSize)
	offset = max(offset, 0)

	rows, total, err := n.nodes.ListNodes(ctx, tenantID, search, projectName, operation, dormantOnly, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defaults := run.TaskDefaults{Timeout: n.defaultTimeout}
	out := make([]NodeCatalogEntry, 0, len(rows))
	for _, r := range rows {
		timeout, declared := run.EffectiveTimeout(r.TimeoutSeconds, defaults)
		out = append(out, NodeCatalogEntry{NodeSummary: *r, Timeout: timeout, TimeoutDeclared: declared})
	}
	return out, total, nil
}

// ListNodeNames returns the distinct table names of the nodes ListNodes lists
// for tenantID, only projectName's when it is not empty.
func (n *Nodes) ListNodeNames(ctx context.Context, tenantID, projectName string) ([]string, error) {
	return n.nodes.ListNodeNames(ctx, tenantID, projectName)
}

// ListNodeProjects returns the distinct project names of the nodes ListNodes
// lists for tenantID.
func (n *Nodes) ListNodeProjects(ctx context.Context, tenantID string) ([]string, error) {
	return n.nodes.ListNodeProjects(ctx, tenantID)
}
