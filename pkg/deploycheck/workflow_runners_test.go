package deploycheck

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// githubHostedLabels are the runner labels GitHub's own machines answer to.
// continuo has no self-hosted runners, so every workflow job names one of them.
var githubHostedLabels = []string{
	"ubuntu-latest", "ubuntu-24.04", "ubuntu-22.04",
	"ubuntu-24.04-arm", "ubuntu-22.04-arm",
	"windows-latest", "windows-2025", "windows-2022",
	"macos-latest", "macos-15", "macos-14",
}

// localWorkflowPrefix starts a call to a reusable workflow of the caller's own
// checkout. GitHub runs that file at the caller's commit.
const localWorkflowPrefix = "./.github/workflows/"

// callerRunner matches a runs-on that takes the label its caller passes as the
// input runner, and a label of its own when no caller passes one.
var callerRunner = regexp.MustCompile(`^\$\{\{ inputs\.runner \|\| '([^']*)' \}\}$`)

// runnerWorkflow is the part of a workflow jobsOffGitHubHostedRunners reads:
// the events that start it, and each job's runs-on and, for a job that calls a
// reusable workflow, its uses and the inputs it passes.
type runnerWorkflow struct {
	On   yaml.Node `yaml:"on"`
	Jobs map[string]struct {
		RunsOn yaml.Node         `yaml:"runs-on"`
		Uses   string            `yaml:"uses"`
		With   map[string]string `yaml:"with"`
	} `yaml:"jobs"`
}

// runnerInputs is the part of a workflow's events that declares inputs: each
// input's default, for a run a workflow calls and for one started by hand.
type runnerInputs struct {
	Call     inputDefaults `yaml:"workflow_call"`
	Dispatch inputDefaults `yaml:"workflow_dispatch"`
}

type inputDefaults struct {
	Inputs map[string]struct {
		Default string `yaml:"default"`
	} `yaml:"inputs"`
}

// openRunnerInputs returns one line per way a run can get an input runner that
// is not a GitHub-hosted label, other than from a job that calls the workflow:
// the default of workflow_call, and a run started by hand, which takes any
// text.
func openRunnerInputs(file string, on yaml.Node) ([]string, error) {
	// Events written as one name or a list of names declare no input.
	if on.Kind != yaml.MappingNode {
		return nil, nil
	}
	var inputs runnerInputs
	if err := on.Decode(&inputs); err != nil {
		return nil, fmt.Errorf("read the inputs of %s: %w", file, err)
	}
	var open []string
	if label := inputs.Call.Inputs["runner"].Default; label != "" && !slices.Contains(githubHostedLabels, label) {
		open = append(open, fmt.Sprintf("%s: the input runner of workflow_call defaults to %q, which is not one GitHub-hosted runner label (%s)", file, label, strings.Join(githubHostedLabels, ", ")))
	}
	if _, declared := inputs.Dispatch.Inputs["runner"]; declared {
		open = append(open, fmt.Sprintf("%s: workflow_dispatch has an input runner, so a run started by hand can name any runner", file))
	}
	return open, nil
}

// namesAGitHubHostedLabel reports whether a runs-on is one GitHub-hosted label,
// or the input runner with a GitHub-hosted label to fall back on.
func namesAGitHubHostedLabel(runsOn yaml.Node) bool {
	if runsOn.Kind != yaml.ScalarNode {
		return false
	}
	label := runsOn.Value
	if m := callerRunner.FindStringSubmatch(label); m != nil {
		label = m[1]
	}
	return slices.Contains(githubHostedLabels, label)
}

// offLabelLine is the line jobsOffGitHubHostedRunners returns for a job whose
// runs-on is not one GitHub-hosted label.
func offLabelLine(file, job, runsOn string) string {
	return fmt.Sprintf("%s: job %q runs on %s, which is not one GitHub-hosted runner label (%s)", file, job, runsOn, strings.Join(githubHostedLabels, ", "))
}

// jobsOffGitHubHostedRunners returns one line per job of the workflow file that
// may run on a runner other than a GitHub-hosted one, in job-name order, after
// the lines of openRunnerInputs.
// scanned names the workflow files under .github/workflows that the caller
// checks too.
//
// A runs-on counts when it is a label list, an expression, a runner group or
// any single label but a GitHub-hosted one: with each of them GitHub may pick,
// or only picks, a self-hosted runner. One expression passes, the input runner
// with a GitHub-hosted label to fall back on, since every source of that input
// is checked: openRunnerInputs reads the workflow's own, and a job that calls a
// workflow of this checkout counts when the runner it passes is not such a
// label.
//
// A job that calls a reusable workflow has no runs-on of its own. A call to a
// scanned workflow of this checkout passes, since GitHub runs that file at the
// caller's commit and its jobs are checked in their own file. A call to a
// workflow in another repository, or in this repository at a ref, counts: a
// called workflow with the caller's owner may use the caller's self-hosted
// runners, and this check cannot read it.
func jobsOffGitHubHostedRunners(file string, content []byte, scanned []string) ([]string, error) {
	var wf runnerWorkflow
	if err := yaml.Unmarshal(content, &wf); err != nil {
		return nil, fmt.Errorf("parse %s: %w", file, err)
	}
	off, err := openRunnerInputs(file, wf.On)
	if err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		runsOn := job.RunsOn
		switch {
		case runsOn.Kind == 0 && job.Uses != "":
			callee, local := strings.CutPrefix(job.Uses, localWorkflowPrefix)
			switch {
			case !local:
				off = append(off, fmt.Sprintf("%s: job %q calls %s, a workflow outside this checkout whose runners this check cannot read", file, name, job.Uses))
			case !slices.Contains(scanned, callee):
				off = append(off, fmt.Sprintf("%s: job %q calls %s, which is not a workflow file directly under .github/workflows", file, name, job.Uses))
			}
			if runner, passed := job.With["runner"]; passed && !slices.Contains(githubHostedLabels, runner) {
				off = append(off, fmt.Sprintf("%s: job %q passes %s the runner %q, which is not one GitHub-hosted runner label (%s)", file, name, job.Uses, runner, strings.Join(githubHostedLabels, ", ")))
			}
		case runsOn.Kind == 0:
			off = append(off, fmt.Sprintf("%s: job %q names no runs-on", file, name))
		case !namesAGitHubHostedLabel(runsOn):
			raw, err := yaml.Marshal(&runsOn)
			if err != nil {
				return nil, fmt.Errorf("render runs-on of job %q in %s: %w", name, file, err)
			}
			off = append(off, offLabelLine(file, name, strings.TrimSpace(string(raw))))
		}
	}
	return off, nil
}

// Every workflow job runs on one GitHub-hosted runner label, its own or the one
// its caller passes, or calls a workflow of this checkout whose jobs do. continuo keeps no self-hosted
// runner, so a job routed to one would wait for a runner that never comes
// instead of failing.
func TestEveryWorkflowJobRunsOnAGitHubHostedRunner(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(repoRoot(t), ".github", "workflows", "*.y*ml"))
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("found no workflow under .github/workflows")
	}
	scanned := make([]string, 0, len(files))
	for _, path := range files {
		scanned = append(scanned, filepath.Base(path))
	}
	for _, path := range files {
		content, err := os.ReadFile(path) //nolint:gosec // G304: path comes from a glob under repoRoot(t), not external input
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		off, err := jobsOffGitHubHostedRunners(filepath.Base(path), content, scanned)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range off {
			t.Errorf("%s; continuo has no self-hosted runners", line)
		}
	}
}

func TestJobsOffGitHubHostedRunnersNamesEveryOtherRunsOn(t *testing.T) {
	cases := []struct {
		name   string
		runsOn string
		off    bool
	}{
		{name: "an arm64 GitHub-hosted label", runsOn: "ubuntu-24.04-arm"},
		{name: "a quoted GitHub-hosted label with a comment", runsOn: `"ubuntu-latest" # GitHub-hosted`},
		{name: "a bare self-hosted", runsOn: "self-hosted", off: true},
		{name: "a label list", runsOn: "[self-hosted, kind]", off: true},
		{name: "a list holding one GitHub-hosted label", runsOn: "[ubuntu-latest]", off: true},
		{name: "an expression", runsOn: "${{ github.event.pull_request.head.repo.fork && 'ubuntu-latest' || 'self-hosted' }}", off: true},
		{name: "the caller's runner, a GitHub-hosted label without one", runsOn: "${{ inputs.runner || 'ubuntu-24.04' }}"},
		{name: "the caller's runner, self-hosted without one", runsOn: "${{ inputs.runner || 'self-hosted' }}", off: true},
		{name: "the caller's runner, nothing without one", runsOn: "${{ inputs.runner }}", off: true},
		{name: "another input", runsOn: "${{ inputs.machine || 'ubuntu-24.04' }}", off: true},
		{name: "a custom label that looks GitHub-hosted", runsOn: "ubuntu-build", off: true},
		{name: "a single custom label", runsOn: "kind", off: true},
		{name: "a runner group", runsOn: "{group: builders}", off: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf := fmt.Sprintf("jobs:\n  build:\n    runs-on: %s\n    steps:\n      - run: true\n", tc.runsOn)
			off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.off && (len(off) != 1 || !strings.HasPrefix(off[0], `w.yml: job "build" runs on `)) {
				t.Errorf("runs-on %s: got %q, want one line naming job build", tc.runsOn, off)
			}
			if !tc.off && len(off) != 0 {
				t.Errorf("runs-on %s: got %q, want none", tc.runsOn, off)
			}
		})
	}
}

func TestJobsOffGitHubHostedRunnersChecksEveryReusableWorkflowCall(t *testing.T) {
	scanned := []string{"w.yml", "install-test.yml"}
	cases := []struct {
		name string
		uses string
		want string
	}{
		{name: "a scanned workflow of this checkout", uses: "./.github/workflows/install-test.yml"},
		{
			name: "a workflow of this checkout that is not scanned",
			uses: "./.github/workflows/missing.yml",
			want: `w.yml: job "gate" calls ./.github/workflows/missing.yml, which is not a workflow file directly under .github/workflows`,
		},
		{
			name: "a workflow in a folder under .github/workflows",
			uses: "./.github/workflows/sub/install-test.yml",
			want: `w.yml: job "gate" calls ./.github/workflows/sub/install-test.yml, which is not a workflow file directly under .github/workflows`,
		},
		{
			name: "a workflow in another repository",
			uses: "octo-org/ci/.github/workflows/build.yml@v1",
			want: `w.yml: job "gate" calls octo-org/ci/.github/workflows/build.yml@v1, a workflow outside this checkout whose runners this check cannot read`,
		},
		{
			name: "a workflow of this repository at a ref",
			uses: "carolsimone/continuo/.github/workflows/install-test.yml@main",
			want: `w.yml: job "gate" calls carolsimone/continuo/.github/workflows/install-test.yml@main, a workflow outside this checkout whose runners this check cannot read`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf := fmt.Sprintf("jobs:\n  gate:\n    uses: %s\n", tc.uses)
			off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), scanned)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.want != "" {
				want = []string{tc.want}
			}
			if !slices.Equal(off, want) {
				t.Errorf("uses %s: got %q, want %q", tc.uses, off, want)
			}
		})
	}
}

func TestJobsOffGitHubHostedRunnersChecksTheRunnerACallerPasses(t *testing.T) {
	cases := []struct {
		name   string
		runner string
		off    bool
	}{
		{name: "a GitHub-hosted label", runner: "ubuntu-24.04-arm"},
		{name: "self-hosted", runner: "self-hosted", off: true},
		{name: "an expression", runner: "${{ vars.RUNNER }}", off: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf := fmt.Sprintf("jobs:\n  gate:\n    uses: ./.github/workflows/ci.yml\n    with:\n      runner: %s\n", tc.runner)
			off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), []string{"ci.yml"})
			if err != nil {
				t.Fatal(err)
			}
			if tc.off && (len(off) != 1 || !strings.HasPrefix(off[0], `w.yml: job "gate" passes ./.github/workflows/ci.yml the runner `)) {
				t.Errorf("runner %s: got %q, want one line naming job gate", tc.runner, off)
			}
			if !tc.off && len(off) != 0 {
				t.Errorf("runner %s: got %q, want none", tc.runner, off)
			}
		})
	}
}

func TestJobsOffGitHubHostedRunnersChecksTheInputRunner(t *testing.T) {
	cases := []struct {
		name string
		on   string
		want string
	}{
		{name: "no input", on: "{pull_request: null, workflow_dispatch: null}"},
		{name: "one event", on: "push"},
		{name: "a list of events", on: "[push, pull_request]"},
		{name: "a caller's input with no default", on: "{workflow_call: {inputs: {runner: {type: string}}}}"},
		{name: "a caller's input with a GitHub-hosted default", on: "{workflow_call: {inputs: {runner: {type: string, default: ubuntu-24.04}}}}"},
		{
			name: "a caller's input with a self-hosted default",
			on:   "{workflow_call: {inputs: {runner: {type: string, default: self-hosted}}}}",
			want: `w.yml: the input runner of workflow_call defaults to "self-hosted", which is not one GitHub-hosted runner label`,
		},
		{
			name: "an input of a run started by hand",
			on:   "{workflow_dispatch: {inputs: {runner: {type: string, default: ubuntu-24.04}}}}",
			want: "w.yml: workflow_dispatch has an input runner, so a run started by hand can name any runner",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf := fmt.Sprintf("on: %s\njobs:\n  build:\n    runs-on: ${{ inputs.runner || 'ubuntu-24.04' }}\n", tc.on)
			off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" && len(off) != 0 {
				t.Errorf("on %s: got %q, want none", tc.on, off)
			}
			if tc.want != "" && (len(off) != 1 || !strings.HasPrefix(off[0], tc.want)) {
				t.Errorf("on %s: got %q, want one line that starts with %q", tc.on, off, tc.want)
			}
		})
	}
}

func TestJobsOffGitHubHostedRunnersNamesAJobWithNoRunsOn(t *testing.T) {
	wf := "jobs:\n  bare:\n    steps:\n      - run: true\n"
	off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{`w.yml: job "bare" names no runs-on`}; !slices.Equal(off, want) {
		t.Errorf("got %q, want %q", off, want)
	}
}

func TestJobsOffGitHubHostedRunnersListsJobsInNameOrder(t *testing.T) {
	wf := "jobs:\n  zeta:\n    runs-on: self-hosted\n  alpha:\n    runs-on: kind\n  mid:\n    runs-on: ubuntu-latest\n"
	off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{offLabelLine("w.yml", "alpha", "kind"), offLabelLine("w.yml", "zeta", "self-hosted")}
	if !slices.Equal(off, want) {
		t.Errorf("got %q, want %q", off, want)
	}
}
