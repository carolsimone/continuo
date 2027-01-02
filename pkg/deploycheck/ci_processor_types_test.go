package deploycheck

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// ciCallerRunner is the runs-on of a ci-sharded job that tests continuo's own
// code or images: the machine the caller names, and x86 without one.
const ciCallerRunner = "${{ inputs.runner || 'ubuntu-24.04' }}"

// A pull request and a push to main run every ci-sharded job on x86. The jobs
// that test continuo's own code and images take the machine type a caller
// passes, all of them: the images job builds for its own machine only, and the
// e2e shards and the installs run those images.
func TestCIShardedRunsOnX86UnlessACallerNamesTheRunner(t *testing.T) {
	fromCaller := []string{"go-tests", "images", "e2e", "install"}
	wf := readCIShardedWorkflow(t)
	for _, name := range fromCaller {
		if _, ok := wf.Jobs[name]; !ok {
			t.Errorf("ci-sharded.yml has no job %s", name)
		}
	}
	for name, job := range wf.Jobs {
		runsOn := job.RunsOn.Value
		switch {
		case slices.Contains(fromCaller, name):
			if runsOn != ciCallerRunner {
				t.Errorf("the job %s of ci-sharded.yml runs on %q, want %q", name, runsOn, ciCallerRunner)
			}
		case !strings.HasPrefix(runsOn, "ubuntu-") || strings.HasSuffix(runsOn, "-arm"):
			t.Errorf("the job %s of ci-sharded.yml runs on %q, want an x86 Ubuntu runner", name, runsOn)
		}
	}
}

// A release of continuo publishes its charts only when ci-sharded passed on
// arm64 on the tagged commit, since pull requests and main run it on x86. The
// call grants every permission the called jobs ask for: GitHub refuses to start
// a run whose called workflow asks for more than its caller grants.
func TestAReleaseWaitsForCIOnArm64(t *testing.T) {
	var release struct {
		Jobs map[string]struct {
			Uses        string            `yaml:"uses"`
			If          string            `yaml:"if"`
			Needs       jobNeeds          `yaml:"needs"`
			With        map[string]string `yaml:"with"`
			Permissions map[string]string `yaml:"permissions"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "release.yml")), &release); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	call, ok := release.Jobs["ci-arm64"]
	if !ok {
		t.Fatal("release.yml has no job ci-arm64")
	}
	if want := localWorkflowPrefix + "ci-sharded.yml"; call.Uses != want {
		t.Errorf("the job ci-arm64 of release.yml uses %q, want %s", call.Uses, want)
	}
	if runner := call.With["runner"]; !strings.HasSuffix(runner, "-arm") {
		t.Errorf("the job ci-arm64 of release.yml passes the runner %q, want an arm64 one", runner)
	}
	if want := "github.event_name == 'push'"; call.If != want {
		t.Errorf("the job ci-arm64 of release.yml runs if %q, want %q: a run started by hand releases nothing", call.If, want)
	}
	if needs := release.Jobs["publish-chart"].Needs; !slices.Contains(needs, "ci-arm64") {
		t.Errorf("the job publish-chart of release.yml needs %q, want ci-arm64 among them", needs)
	}

	ci := readCIShardedWorkflow(t)
	// A newer run of a group cancels the older one, and a run started by hand
	// on the tag has the release's ref.
	if group := ci.Concurrency.Group; !strings.Contains(group, "github.ref") || !strings.Contains(group, "inputs.runner") {
		t.Errorf("the concurrency group of ci-sharded.yml is %q, want it to name github.ref and inputs.runner: a run started by hand on the tag would cancel the release's", group)
	}

	rank := map[string]int{"": 0, "none": 0, "read": 1, "write": 2}
	asked := map[string]map[string]string{"the workflow": ci.Permissions}
	for name, job := range ci.Jobs {
		asked["the job "+name] = job.Permissions
	}
	for who, permissions := range asked {
		for scope, want := range permissions {
			if got := call.Permissions[scope]; rank[got] < rank[want] {
				t.Errorf("the job ci-arm64 of release.yml grants %s %q, but %s of ci-sharded.yml asks for %q", scope, got, who, want)
			}
		}
	}
}
