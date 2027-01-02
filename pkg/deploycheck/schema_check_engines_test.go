package deploycheck

import (
	"slices"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/warehouse"
	"gopkg.in/yaml.v3"
)

// schemaCheckRun is the command that runs the e2e tests of every warehouse engine on a
// stack: the schema check test, the fix contract test and the backfill test
// (schema_check_test.go, fix_contract_test.go and backfill_test.go in tests/e2e).
const schemaCheckRun = "docker exec e2e-runner go test -v -count=1 -timeout 100m -run '^TestE2E_(SchemaCheck|FixContract|Backfill)_' /app/tests/e2e/..."

// ci-sharded runs these tests on Postgres, with the rest of the e2e suite.
// warehouse-e2e.yml runs them on every other engine, so an engine added to
// pkg/warehouse gets a run there, on a stack that starts with it.
func TestEveryWarehouseEngineRunsTheSchemaCheckTest(t *testing.T) {
	var workflow ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "warehouse-e2e.yml")), &workflow); err != nil {
		t.Fatalf("parse warehouse-e2e.yml: %v", err)
	}
	job := workflow.Jobs["schema-check"]
	want := slices.DeleteFunc(slices.Clone(warehouse.Engines()), func(engine string) bool { return engine == "postgres" })
	slices.Sort(want)
	got := slices.Sorted(slices.Values(job.Strategy.Matrix.Engine))
	if !slices.Equal(got, want) {
		t.Errorf("the job schema-check of warehouse-e2e.yml runs on %q, want every engine of pkg/warehouse but postgres: %q", got, want)
	}
	if !slices.ContainsFunc(job.Steps, func(step ciStep) bool { return step.If == "" && strings.TrimSpace(step.Run) == schemaCheckRun }) {
		t.Errorf("the job schema-check of warehouse-e2e.yml has no step that runs %q", schemaCheckRun)
	}
}

// The compose Trino has no login, so a stack that names no address for it
// publishes it on the loopback address alone: no other machine reaches it.
func TestTheComposeTrinoIsPublishedOnLoopbackByDefault(t *testing.T) {
	var compose composePorts
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "docker-compose.yml")), &compose); err != nil {
		t.Fatalf("parse docker-compose.yml: %v", err)
	}
	ports := compose.Services["seed-load-trino"].Ports
	if len(ports) == 0 {
		t.Fatal("seed-load-trino publishes no port, so a Job in kind cannot reach it")
	}
	for _, entry := range ports {
		published, err := interpolateDefaults(entry.Value)
		if err != nil {
			t.Fatalf("line %d: %v", entry.Line, err)
		}
		if !strings.HasPrefix(published, "127.0.0.1:") {
			t.Errorf("seed-load-trino is published as %q (line %d), want it on 127.0.0.1", published, entry.Line)
		}
	}
}

// A release of continuo publishes its charts only when the schema check test
// passed on every engine.
func TestAReleaseWaitsForTheSchemaCheckTest(t *testing.T) {
	var release struct {
		Jobs map[string]struct {
			Uses  string   `yaml:"uses"`
			Needs jobNeeds `yaml:"needs"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "release.yml")), &release); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	if uses := release.Jobs["warehouse-e2e"].Uses; uses != "./.github/workflows/warehouse-e2e.yml" {
		t.Errorf("the job warehouse-e2e of release.yml uses %q, want ./.github/workflows/warehouse-e2e.yml", uses)
	}
	if needs := release.Jobs["publish-chart"].Needs; !slices.Contains(needs, "warehouse-e2e") {
		t.Errorf("the job publish-chart of release.yml needs %q, want warehouse-e2e among them", needs)
	}
}
