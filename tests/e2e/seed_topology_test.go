package e2e

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/topologyartifact"
	"github.com/google/uuid"
)

// topoNode is one node of the fixed e2e topology seeded into the topology.
type topoNode struct {
	table    string   // table_name; unique_id is "e2e_schema."+table
	project  string   // service-1|2|3
	schedule string   // schedule_name (tag)
	upstream []string // upstream table names (same schema)
}

// e2eTopologyNodes is the full e2e topology, the single source of truth for
// every test that announces it.
var e2eTopologyNodes = []topoNode{
	{"seed_table_1", "service-1", "seed", nil},
	{"seed_table_2", "service-1", "seed", nil},
	{"seed_table_3", "service-1", "seed", nil},
	{"table_a", "service-1", "e2e-schedule", []string{"seed_table_1"}},
	{"table_b", "service-1", "e2e-schedule", []string{"seed_table_2"}},
	{"table_c", "service-1", "e2e-schedule", []string{"seed_table_3"}},
	{"table_d", "service-3", "e2e-schedule", []string{"table_a", "table_b"}},
	{"table_e", "service-3", "e2e-schedule", []string{"table_b", "table_c"}},
	{"table_f", "service-3", "e2e-schedule", []string{"table_a", "table_c"}},
	{"table_g", "service-2", "e2e-schedule", []string{"table_d", "table_e"}},
	{"table_h", "service-2", "e2e-schedule", []string{"table_e", "table_f"}},
	{"table_i", "service-3", "e2e-schedule", []string{"table_g", "table_h"}},
	{"table_j", "service-3", "e2e-schedule", []string{"table_g", "table_h"}},
	{"ftable_a", "service-1", "e2e-schedule-failure", nil},
	{"ftable_b", "service-1", "e2e-schedule-failure", nil},
	{"ftable_c", "service-3", "e2e-schedule-failure", []string{"ftable_a", "ftable_b"}},
	{"ftable_d", "service-2", "e2e-schedule-failure", []string{"ftable_c"}},
	{"ftable_e", "service-2", "e2e-schedule-failure", []string{"ftable_c"}},
	{"ftable_f", "service-3", "e2e-schedule-failure", []string{"ftable_d", "ftable_e"}},
	{"ftable_g", "service-3", "e2e-schedule-failure", []string{"ftable_a"}},
	{"ftable_h", "service-2", "e2e-schedule-failure", []string{"ftable_g"}},
	{"rel_probe", "service-1", "rel-probe", nil},
	{retryTable, "service-1", retryScheduleName, nil},
	{deadlineTable, "service-1", deadlineScheduleName, nil},
	{deadlineDownTable, "service-1", deadlineScheduleName, []string{deadlineTable}},
	{maskTable, "service-1", maskScheduleName, nil},
	{rowsTable, "service-1", rowsScheduleName, nil},
	{rowsOKTable, "service-1", rowsScheduleName, nil},
}

const seedSchemaName = "e2e_schema"

// e2eTimeoutSeconds is the task timeout, in seconds, a node of the topology declares
// (its model's meta.timeout_minutes): only the deadline fixture declares one.
// Every other node gets the install's default.
var e2eTimeoutSeconds = map[string]int{
	deadlineTable: deadlineTimeoutMinutes * 60,
}

// e2eTestCounts assigns a per-node dbt test count to selected nodes so the
// test-operation flows have topology to exercise: seed_table_1 and seed_table_3
// carry tests (test-operation runs dispatch them), while seed_table_2 has none
// (a single-node test on it is gated as no_tests). Nodes absent from this map
// default to 0, which is correct for every non-test run since test_count is
// only consulted for operation=test.
var e2eTestCounts = map[string]int{
	"seed_table_1": 2,
	"seed_table_3": 1,
}

// e2eTopology returns the fixed e2e topology as topology artifact nodes, plus the
// schedules it declares, sorted. Per-project image_tag is read from the
// release-controller's production pointers so the nodes carry the
// content-addressed tag the kind images actually have, and each node carries
// the digest the setup recorded for that image, since the worker runs no
// image named by tag alone.
func e2eTopology(t *testing.T, ctx context.Context, clients *testClients) ([]topologyartifact.Node, []string) {
	t.Helper()

	// A prior release test may have mutated the production pointers; re-establish the
	// baseline pointers before reading each project's image tag.
	seedBaselineProductionPointers(t, ctx, clients)

	images := map[string]projectImage{}
	for _, svc := range []string{"service-1", "service-2", "service-3"} {
		images[svc] = readProjectImage(t, ctx, clients, svc)
	}

	scheduleSet := map[string]bool{}
	nodes := make([]topologyartifact.Node, 0, len(e2eTopologyNodes))
	for _, n := range e2eTopologyNodes {
		scheduleSet[n.schedule] = true
		ups := make([]string, 0, len(n.upstream))
		for _, u := range n.upstream {
			ups = append(ups, seedSchemaName+"."+u)
		}
		// node_type drives the run reader: seed upstreams are pulled into a
		// model's run only when typed "dbt-seed". The e2e project's only seeds
		// are the seed_table_* files; everything else is a dbt model.
		nodeType := "dbt-model"
		if strings.HasPrefix(n.table, "seed_table") {
			nodeType = "dbt-seed"
		}
		nodes = append(nodes, topologyartifact.Node{
			UniqueID:           seedSchemaName + "." + n.table,
			SchemaName:         seedSchemaName,
			TableName:          n.table,
			ResolvedRelationID: seedSchemaName + "." + n.table,
			ProjectName:        n.project,
			NodeType:           nodeType,
			ImageTag:           images[n.project].tag,
			ImageDigest:        images[n.project].digest,
			Schedule:           n.schedule,
			UpstreamUniqueIDs:  ups,
			TestCount:          e2eTestCounts[n.table],
			TimeoutSeconds:     e2eTimeoutSeconds[n.table],
		})
	}
	schedules := make([]string, 0, len(scheduleSet))
	for s := range scheduleSet {
		schedules = append(schedules, s)
	}
	sort.Strings(schedules)
	return nodes, schedules
}

// projectImage is the image a node of a project runs: the tag of the
// project's production pointer and the digest the setup recorded for it.
type projectImage struct{ tag, digest string }

// readProjectImage returns project's image, by its production pointer's tag
// and the digest .image-digests records for that tag: the worker runs no
// image named by tag alone.
func readProjectImage(t *testing.T, ctx context.Context, clients *testClients, project string) projectImage {
	t.Helper()
	tag := readProjectImageTag(t, ctx, clients, project)
	return projectImage{tag: tag, digest: recordedJobImage(t, project+":"+tag).Digest()}
}

// seedTopology installs the full e2e topology through release-controller's
// announce-topology: release-controller writes the artifact, takes the next
// promotion seq and queues release.promoted:v1, which both readers apply on the
// path a promoted release takes — catalog's Neo4j :Node/:DEPENDS_ON and the
// default tenant's :Meta, and run-controller's topology_nodes and the live release, from
// which run-controller reads each schedule's models. It returns once both have applied
// it and run-controller's live release has a model of every schedule the topology declares.
// It skips validation, so it can seed any topology, including the
// intentionally failing ftable_* schedules whose runs fail at execution time. It
// returns the announcement, whose promotion seq new runs carry.
//
// Seed *data* (e2e_schema.seed_table_*) is materialized separately by
// setup.sh's `dbt seed` step; this only establishes the topology graph.
func seedTopology(t *testing.T, ctx context.Context, clients *testClients) announceResult {
	t.Helper()
	nodes, schedules := e2eTopology(t, ctx, clients)
	res := announceTopology(t, ctx, "e2e-seed-"+uuid.NewString()[:8], nodes)
	waitForAnnouncedTopology(t, ctx, clients, res, schedules)
	return res
}
