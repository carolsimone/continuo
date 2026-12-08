package deploycheck

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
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

// runnerWorkflow is the part of a workflow jobsOffGitHubHostedRunners reads:
// each job's runs-on and, for a job that calls a reusable workflow, its uses.
type runnerWorkflow struct {
	Jobs map[string]struct {
		RunsOn yaml.Node `yaml:"runs-on"`
		Uses   string    `yaml:"uses"`
	} `yaml:"jobs"`
}

// jobsOffGitHubHostedRunners returns one line per job of the workflow file
// whose runs-on is not a single GitHub-hosted label, in job-name order.
//
// A label list, an expression, a runner group and any other single label count
// as off GitHub's runners: with each of them GitHub may pick, or only picks, a
// self-hosted runner. A job that calls a reusable workflow has no runs-on of
// its own; the called workflow's jobs are checked in their own file.
func jobsOffGitHubHostedRunners(file string, content []byte) ([]string, error) {
	var wf runnerWorkflow
	if err := yaml.Unmarshal(content, &wf); err != nil {
		return nil, fmt.Errorf("parse %s: %w", file, err)
	}
	var off []string
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		runsOn := job.RunsOn
		switch {
		case runsOn.Kind == 0 && job.Uses != "":
			continue
		case runsOn.Kind == 0:
			off = append(off, fmt.Sprintf("%s: job %q names no runs-on", file, name))
		case runsOn.Kind != yaml.ScalarNode || strings.Contains(runsOn.Value, "${{") || !slices.Contains(githubHostedLabels, runsOn.Value):
			raw, err := yaml.Marshal(&runsOn)
			if err != nil {
				return nil, fmt.Errorf("render runs-on of job %q in %s: %w", name, file, err)
			}
			off = append(off, fmt.Sprintf("%s: job %q runs on %s", file, name, strings.TrimSpace(string(raw))))
		}
	}
	return off, nil
}

// Every workflow job runs on one GitHub-hosted runner label. continuo keeps no
// self-hosted runner, so a job routed to one would wait for a runner that never
// comes instead of failing.
func TestEveryWorkflowJobRunsOnAGitHubHostedRunner(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(repoRoot(t), ".github", "workflows", "*.y*ml"))
	if err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("found no workflow under .github/workflows")
	}
	for _, path := range files {
		content, err := os.ReadFile(path) //nolint:gosec // G304: path comes from a glob under repoRoot(t), not external input
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		off, err := jobsOffGitHubHostedRunners(filepath.Base(path), content)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range off {
			t.Errorf("%s, which is not one GitHub-hosted runner label (%s); continuo has no self-hosted runners", line, strings.Join(githubHostedLabels, ", "))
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
		{name: "a custom label that looks GitHub-hosted", runsOn: "ubuntu-build", off: true},
		{name: "a single custom label", runsOn: "kind", off: true},
		{name: "a runner group", runsOn: "{group: builders}", off: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wf := fmt.Sprintf("jobs:\n  build:\n    runs-on: %s\n    steps:\n      - run: true\n", tc.runsOn)
			off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf))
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

func TestJobsOffGitHubHostedRunnersSkipsAReusableWorkflowCall(t *testing.T) {
	wf := "jobs:\n  gate:\n    uses: ./.github/workflows/install-test.yml\n  bare:\n    steps:\n      - run: true\n"
	off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{`w.yml: job "bare" names no runs-on`}; !slices.Equal(off, want) {
		t.Errorf("got %q, want %q", off, want)
	}
}

func TestJobsOffGitHubHostedRunnersListsJobsInNameOrder(t *testing.T) {
	wf := "jobs:\n  zeta:\n    runs-on: self-hosted\n  alpha:\n    runs-on: kind\n  mid:\n    runs-on: ubuntu-latest\n"
	off, err := jobsOffGitHubHostedRunners("w.yml", []byte(wf))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`w.yml: job "alpha" runs on kind`, `w.yml: job "zeta" runs on self-hosted`}
	if !slices.Equal(off, want) {
		t.Errorf("got %q, want %q", off, want)
	}
}
