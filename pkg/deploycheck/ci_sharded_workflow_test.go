package deploycheck

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// labelerRules is the part of .github/labeler.yml these tests read: each
// label's changed-files rules.
type labelerRules map[string][]struct {
	ChangedFiles []map[string][]string `yaml:"changed-files"`
}

// jobNeeds is a job's needs, written as one job name or a list of them.
type jobNeeds []string

func (n *jobNeeds) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		*n = jobNeeds{node.Value}
		return nil
	}
	return node.Decode((*[]string)(n))
}

// ciWorkflow is the part of a workflow these tests read: its concurrency group,
// permissions and env, and each job's runner, needs, condition, permissions,
// outputs, environment, strategy and steps.
type ciWorkflow struct {
	Concurrency struct {
		Group string `yaml:"group"`
	} `yaml:"concurrency"`
	Permissions map[string]string `yaml:"permissions"`
	Env         map[string]string `yaml:"env"`
	Jobs        map[string]struct {
		RunsOn      yaml.Node         `yaml:"runs-on"`
		Needs       jobNeeds          `yaml:"needs"`
		If          string            `yaml:"if"`
		Permissions map[string]string `yaml:"permissions"`
		Outputs     map[string]string `yaml:"outputs"`
		Env         map[string]string `yaml:"env"`
		Strategy    ciStrategy        `yaml:"strategy"`
		Steps       []ciStep          `yaml:"steps"`
	} `yaml:"jobs"`
}

// ciStrategy is the part of a job's strategy these tests read: its matrix.
type ciStrategy struct {
	Matrix ciMatrix `yaml:"matrix"`
}

// ciMatrix is a job's matrix: the modes of the install job and the warehouse
// engines of the identity test's. A matrix written as an expression has neither.
type ciMatrix struct {
	Mode   []string
	Engine []string
}

func (m *ciMatrix) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return nil
	}
	var fields struct {
		Mode   []string `yaml:"mode"`
		Engine []string `yaml:"engine"`
	}
	if err := node.Decode(&fields); err != nil {
		return err
	}
	m.Mode, m.Engine = fields.Mode, fields.Engine
	return nil
}

// ciStep is the part of a workflow step these tests read.
type ciStep struct {
	ID   string            `yaml:"id"`
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
}

// readCIShardedWorkflow parses .github/workflows/ci-sharded.yml.
func readCIShardedWorkflow(t *testing.T) ciWorkflow {
	t.Helper()
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "ci-sharded.yml")), &wf); err != nil {
		t.Fatalf("parse ci-sharded.yml: %v", err)
	}
	return wf
}

// docsLabelGlobs returns the globs of the area/docs label, a brace list split
// into its items: the files a pull request may change and still be docs-only.
func docsLabelGlobs(t *testing.T) []string {
	t.Helper()
	var rules labelerRules
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "labeler.yml")), &rules); err != nil {
		t.Fatalf("parse .github/labeler.yml: %v", err)
	}
	docs := rules["area/docs"]
	if len(docs) != 1 || len(docs[0].ChangedFiles) != 1 {
		t.Fatalf("area/docs in .github/labeler.yml has %d rules, want one changed-files rule", len(docs))
	}
	globs, ok := docs[0].ChangedFiles[0]["all-globs-to-all-files"]
	if !ok || len(globs) != 1 {
		t.Fatalf("area/docs in .github/labeler.yml is not one all-globs-to-all-files glob: %v", docs[0].ChangedFiles[0])
	}
	glob := globs[0]
	if !strings.HasPrefix(glob, "{") || !strings.HasSuffix(glob, "}") || strings.ContainsAny(glob[1:len(glob)-1], "{}") {
		t.Fatalf("area/docs glob %q is not one brace list with no nested braces", glob)
	}
	return strings.Split(glob[1:len(glob)-1], ",")
}

// ci-sharded's changes job marks a pull request docs-only when every file it
// changes is one the area/docs label counts as documentation. Its filter names
// each item of the label's brace list as its own negated pattern; the job's
// comment in ci-sharded.yml says why.
func TestDocsOnlyFilterMatchesTheDocsLabel(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	changes, ok := wf.Jobs["changes"]
	if !ok {
		t.Fatal("ci-sharded.yml has no changes job")
	}
	var with map[string]string
	checkedOut := false
	for _, step := range changes.Steps {
		if strings.HasPrefix(step.Uses, "actions/checkout@") {
			checkedOut = true
		}
		if strings.HasPrefix(step.Uses, "dorny/paths-filter@") {
			with = step.With
			if !checkedOut {
				t.Error("the changes job runs dorny/paths-filter before actions/checkout: its git diff needs the commit this run tests")
			}
		}
	}
	if with == nil {
		t.Fatal("ci-sharded.yml's changes job has no dorny/paths-filter step")
	}
	// With a token, paths-filter lists a pull request's files through the API:
	// the live pull request rather than the commit this run tests, and at most
	// 3,000 files. An empty token makes it diff the event's base commit against
	// the checked-out merge commit.
	if token, ok := with["token"]; !ok || token != "" {
		t.Errorf("the changes filter's token is %q (set: %v), want it set to '': only a git diff of this run's commit sees every changed file", token, ok)
	}
	if got := with["predicate-quantifier"]; got != "every" {
		t.Errorf("the changes filter's predicate-quantifier is %q, want every: a file is code only when it matches ** and none of the docs patterns", got)
	}
	var filters map[string][]string
	if err := yaml.Unmarshal([]byte(with["filters"]), &filters); err != nil {
		t.Fatalf("parse the changes filter: %v", err)
	}
	want := []string{"**"}
	for _, g := range docsLabelGlobs(t) {
		want = append(want, "!"+g)
	}
	if got := filters["code"]; !slices.Equal(got, want) {
		t.Errorf("the changes filter's code patterns are %q, want %q, from area/docs in .github/labeler.yml", got, want)
	}
}

// The final ci-sharded job is the one required check, so it needs every other
// job: a job it does not need could fail and the pull request still merge.
func TestCIShardedFinalJobNeedsEveryJob(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	final, ok := wf.Jobs["ci-sharded"]
	if !ok {
		t.Fatal("ci-sharded.yml has no ci-sharded job")
	}
	for name := range wf.Jobs {
		if name != "ci-sharded" && !slices.Contains(final.Needs, name) {
			t.Errorf("the ci-sharded job does not need %s", name)
		}
	}
}

// docsOnlySkip is the condition that skips a ci-sharded job on a docs-only
// pull request.
const docsOnlySkip = "needs.changes.outputs.docs-only != 'true'"

// runsDespiteNeeds matches a job condition with a status function that runs
// the job even when a job it needs was skipped or failed.
var runsDespiteNeeds = regexp.MustCompile(`always\(\)|cancelled\(\)|failure\(\)`)

// alwaysRunLine is the line of scripts/ci-sharded-gate.sh that names the jobs
// a docs-only pull request still runs.
var alwaysRunLine = regexp.MustCompile(`(?m)^ALWAYS_RUN='(\[[^']*\])'$`)

// The final job's pass rule lets a docs-only pull request skip every job but
// the gate script's ALWAYS_RUN, so ALWAYS_RUN must be exactly the jobs
// ci-sharded.yml runs on such a pull request: the jobs with no docs-only
// condition and no need on a job that has one. A job in ALWAYS_RUN that the
// workflow skips would fail every docs-only pull request. A job that runs but
// is missing from ALWAYS_RUN could be skipped, for example by a failed need,
// and the gate would still pass.
func TestCIShardedAlwaysRunJobsAreTheOnesDocsOnlyKeeps(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	m := alwaysRunLine.FindStringSubmatch(readRepoFile(t, "scripts", "ci-sharded-gate.sh"))
	if m == nil {
		t.Fatal("scripts/ci-sharded-gate.sh has no ALWAYS_RUN='[...]' line")
	}
	var alwaysRun []string
	if err := json.Unmarshal([]byte(m[1]), &alwaysRun); err != nil {
		t.Fatalf("parse ALWAYS_RUN %s: %v", m[1], err)
	}

	// A job is skipped when its own condition is the docs-only one, or when a
	// job it needs is skipped and its condition does not run it anyway (a
	// status function such as always() does).
	var skipped func(job string) bool
	skipped = func(job string) bool {
		j := wf.Jobs[job]
		if strings.Contains(j.If, docsOnlySkip) {
			return true
		}
		return !runsDespiteNeeds.MatchString(j.If) && slices.ContainsFunc(j.Needs, skipped)
	}
	var runs []string
	for name := range wf.Jobs {
		if name != "ci-sharded" && !skipped(name) {
			runs = append(runs, name)
		}
	}
	slices.Sort(runs)
	slices.Sort(alwaysRun)
	if !slices.Equal(runs, alwaysRun) {
		t.Errorf("a docs-only pull request runs the jobs %q of ci-sharded.yml, but ALWAYS_RUN in scripts/ci-sharded-gate.sh is %q", runs, alwaysRun)
	}
}

// The final job passes a skipped job only on a docs-only pull request
// (scripts/ci-sharded-gate.sh), so no other job may carry a condition that
// skips it: on any other pull request, a fork's included, that skip would fail
// the required check. A job that does nothing in some case, such as
// expire-images on a fork's pull request, conditions its steps instead.
func TestCIShardedJobsSkipOnlyOnDocsOnly(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	for name, job := range wf.Jobs {
		if name == "ci-sharded" || job.If == "" || job.If == docsOnlySkip {
			continue
		}
		t.Errorf("job %s runs only if %q: the final job fails on a skipped job unless the pull request is docs-only; condition its steps instead", name, job.If)
	}
}

// ci-sharded builds images whose base tag resolves from the daemon's own image
// store, such as trino-seed-load's FROM continuo-dbt:latest. Only buildx's
// docker driver reads that store; a docker-container builder looks the tag up
// on docker.io and fails with "pull access denied". The workflow's env pins the
// driver for every job's own processes.
func TestCIShardedBuildsWithTheDockerDriver(t *testing.T) {
	if got := readCIShardedWorkflow(t).Env["BUILDX_BUILDER"]; got != "default" {
		t.Errorf("ci-sharded.yml sets BUILDX_BUILDER to %q, want default: its builds resolve local-only base tags from the daemon's image store", got)
	}
}
