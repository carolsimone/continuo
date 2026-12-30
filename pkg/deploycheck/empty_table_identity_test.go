package deploycheck

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/warehouse"
	"gopkg.in/yaml.v3"
)

const (
	identityJob = "empty-table-identity"
	identityRun = "make test-empty-table-identity ENGINE=${{ matrix.engine }}"
)

// identityFiles are the three files that give a warehouse engine its run of the
// identity test (tests/empty-table-identity).
type identityFiles struct {
	compose, workflow, known string
}

// missingIdentityRuns names what each of engines lacks of a run of the identity
// test: its service of docker-compose.yml, its place in the matrix of the CI
// job, and its list of known differences.
func missingIdentityRuns(engines []string, files identityFiles) ([]string, error) {
	var compose struct {
		Services map[string]stackService `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(files.compose), &compose); err != nil {
		return nil, fmt.Errorf("parse docker-compose.yml: %w", err)
	}
	var workflow ciWorkflow
	if err := yaml.Unmarshal([]byte(files.workflow), &workflow); err != nil {
		return nil, fmt.Errorf("parse ci-sharded.yml: %w", err)
	}
	job := workflow.Jobs[identityJob]
	var known map[string][]string
	if err := yaml.Unmarshal([]byte(files.known), &known); err != nil {
		return nil, fmt.Errorf("parse known_differences.yaml: %w", err)
	}

	var missing []string
	if !slices.ContainsFunc(job.Steps, func(step ciStep) bool { return step.If == "" && strings.TrimSpace(step.Run) == identityRun }) {
		missing = append(missing, fmt.Sprintf("the job %s of ci-sharded.yml has no step that runs %q", identityJob, identityRun))
	}
	for _, engine := range engines {
		service := "empty-table-identity-" + engine
		if compose.Services[service].Build.Args["ENGINE"] != engine {
			missing = append(missing, fmt.Sprintf("%s: docker-compose.yml has no service %s built with ENGINE: %s", engine, service, engine))
		}
		if !slices.Contains(job.Strategy.Matrix.Engine, engine) {
			missing = append(missing, fmt.Sprintf("%s: it is not in the matrix of the job %s of ci-sharded.yml", engine, identityJob))
		}
		if _, ok := known[engine]; !ok {
			missing = append(missing, fmt.Sprintf("%s: tests/empty-table-identity/known_differences.yaml has no list for it, not even an empty one", engine))
		}
	}
	return missing, nil
}

func readIdentityFiles(t *testing.T) identityFiles {
	t.Helper()
	return identityFiles{
		compose:  readRepoFile(t, "docker-compose.yml"),
		workflow: readRepoFile(t, ".github", "workflows", "ci-sharded.yml"),
		known:    readRepoFile(t, "tests", "empty-table-identity", "known_differences.yaml"),
	}
}

// The columns, types and sizes of a release check's empty tables are the ones a
// production run creates, on every warehouse engine continuo supports. Only a
// run of the identity test on the engine's own warehouse shows it, so an engine
// added to pkg/warehouse gets one.
func TestEveryWarehouseEngineRunsTheIdentityTest(t *testing.T) {
	missing, err := missingIdentityRuns(warehouse.Engines(), readIdentityFiles(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range missing {
		t.Error(m)
	}
}

func TestAnEngineWithNoIdentityRunIsNamed(t *testing.T) {
	files := readIdentityFiles(t)
	missing, err := missingIdentityRuns([]string{"postgres", "snowflake"}, files)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 3 || slices.ContainsFunc(missing, func(m string) bool { return !strings.HasPrefix(m, "snowflake: ") }) {
		t.Errorf("missing = %q, want the compose service, the matrix and the known differences of snowflake", missing)
	}

	files.workflow = strings.Replace(files.workflow, identityRun, "true", 1)
	missing, err = missingIdentityRuns([]string{"postgres"}, files)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || !strings.Contains(missing[0], "has no step that runs") {
		t.Errorf("missing = %q, want the CI job's missing step", missing)
	}
}
