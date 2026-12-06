package deploycheck

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// e2eDurationsWorkflow is the part of .github/workflows/e2e-durations.yml
// these tests read.
type e2eDurationsWorkflow struct {
	On struct {
		Schedule []struct {
			Cron string `yaml:"cron"`
		} `yaml:"schedule"`
	} `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Env         map[string]string `yaml:"env"`
	Jobs        map[string]struct {
		Env   map[string]string `yaml:"env"`
		Steps []struct {
			ID   string            `yaml:"id"`
			Uses string            `yaml:"uses"`
			Run  string            `yaml:"run"`
			With map[string]string `yaml:"with"`
			Env  map[string]string `yaml:"env"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// readE2EDurationsWorkflow parses .github/workflows/e2e-durations.yml.
func readE2EDurationsWorkflow(t *testing.T) e2eDurationsWorkflow {
	t.Helper()
	var wf e2eDurationsWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "e2e-durations.yml")), &wf); err != nil {
		t.Fatalf("parse e2e-durations.yml: %v", err)
	}
	return wf
}

// The e2e-durations workflow refreshes tests/e2e/durations.json at least once
// a week, so a new or changed test leaves the shards unbalanced for a week at
// most: each schedule's day-of-month and month fields are *, so it runs in
// every week, on whichever days of the week it names.
func TestE2EDurationsRefreshRunsAtLeastWeekly(t *testing.T) {
	wf := readE2EDurationsWorkflow(t)
	if len(wf.On.Schedule) == 0 {
		t.Fatal("e2e-durations.yml has no schedule")
	}
	for _, s := range wf.On.Schedule {
		f := strings.Fields(s.Cron)
		if len(f) != 5 || f[2] != "*" || f[3] != "*" {
			t.Errorf("e2e-durations.yml's schedule %q does not run in every week: its day-of-month and month fields must be *", s.Cron)
		}
	}
}

// The refresh plans the shards the way ci-sharded does, so the first shard's
// container tests must be read under the name ci-sharded records them under.
func TestE2EDurationsReadsTheReserveCIShardedRecords(t *testing.T) {
	want := readCIShardedWorkflow(t).Env["SHARD_ONE_WORK"]
	if want == "" {
		t.Fatal("ci-sharded.yml sets no SHARD_ONE_WORK")
	}
	if got := readE2EDurationsWorkflow(t).Env["SHARD_ONE_WORK"]; got != want {
		t.Errorf("e2e-durations.yml's SHARD_ONE_WORK is %q, ci-sharded.yml's %q", got, want)
	}
}

// The workflow's own token only reads. The pull request is pushed and opened
// with the e2e-durations App's token, narrowed to contents and pull requests:
// a pull request the workflow token opened would start no workflow, so the
// required checks would never run. The checkout keeps no credential, or git
// would push with the read-only workflow token instead of the App's.
func TestE2EDurationsWritesOnlyWithTheAppToken(t *testing.T) {
	wf := readE2EDurationsWorkflow(t)
	for scope, level := range wf.Permissions {
		if level != "read" {
			t.Errorf("e2e-durations.yml grants its workflow token %s: %s, want read only", scope, level)
		}
	}
	job, ok := wf.Jobs["refresh"]
	if !ok {
		t.Fatal("e2e-durations.yml has no refresh job")
	}
	var appStep string
	var checkedOut, ranScript bool
	for _, step := range job.Steps {
		switch {
		case strings.HasPrefix(step.Uses, "actions/checkout@"):
			checkedOut = true
			if step.With["persist-credentials"] != "false" {
				t.Errorf("e2e-durations.yml's checkout sets persist-credentials %q, want false", step.With["persist-credentials"])
			}
			// The refresh commit goes on top of the checkout, so a run
			// started by hand from another branch must still start from
			// the default branch, or that branch's commits would ride
			// along in the pull request.
			if want := "${{ github.event.repository.default_branch }}"; step.With["ref"] != want {
				t.Errorf("e2e-durations.yml's checkout has ref %q, want %q", step.With["ref"], want)
			}
		case strings.HasPrefix(step.Uses, "actions/create-github-app-token@"):
			appStep = step.ID
			if step.With["app-id"] != "${{ secrets.E2E_DURATIONS_APP_ID }}" || step.With["private-key"] != "${{ secrets.E2E_DURATIONS_APP_PRIVATE_KEY }}" {
				t.Errorf("e2e-durations.yml mints its token from %q and %q, want the E2E_DURATIONS_APP_ID and E2E_DURATIONS_APP_PRIVATE_KEY secrets", step.With["app-id"], step.With["private-key"])
			}
			for input, value := range step.With {
				if !strings.HasPrefix(input, "permission-") {
					continue
				}
				if input != "permission-contents" && input != "permission-pull-requests" || value != "write" {
					t.Errorf("e2e-durations.yml's App token asks for %s: %s, want only permission-contents and permission-pull-requests: write", input, value)
				}
			}
			if step.With["permission-contents"] != "write" || step.With["permission-pull-requests"] != "write" {
				t.Error("e2e-durations.yml's App token does not narrow itself to permission-contents and permission-pull-requests: write")
			}
		case strings.Contains(step.Run, "scripts/refresh-e2e-durations.sh"):
			ranScript = true
			if appStep == "" {
				t.Fatal("e2e-durations.yml runs refresh-e2e-durations.sh before it mints the App token")
			}
			if want := "${{ steps." + appStep + ".outputs.token }}"; step.Env["PR_TOKEN"] != want {
				t.Errorf("refresh-e2e-durations.sh gets PR_TOKEN %q, want %q", step.Env["PR_TOKEN"], want)
			}
			if step.Env["GH_TOKEN"] != "${{ github.token }}" {
				t.Errorf("refresh-e2e-durations.sh reads with GH_TOKEN %q, want the workflow's own token", step.Env["GH_TOKEN"])
			}
		}
	}
	if !checkedOut || !ranScript {
		t.Errorf("e2e-durations.yml's refresh job checks out (%v) and runs refresh-e2e-durations.sh (%v); want both", checkedOut, ranScript)
	}
}

// The refresh plans as many shards as the run it reads planned. The final
// ci-sharded job records that count in shards.txt, beside the merged times in
// the e2e-durations artifact, since the per-shard artifacts are kept for less
// time than the merged one.
func TestCIShardedRecordsTheShardCountWithTheTimes(t *testing.T) {
	final, ok := readCIShardedWorkflow(t).Jobs["ci-sharded"]
	if !ok {
		t.Fatal("ci-sharded.yml has no ci-sharded job")
	}
	for _, step := range final.Steps {
		if strings.HasPrefix(step.Uses, "actions/upload-artifact@") && step.With["name"] == "e2e-durations" {
			paths := strings.Fields(step.With["path"])
			if !slices.Contains(paths, "durations.json") || !slices.Contains(paths, "shards.txt") {
				t.Errorf("the e2e-durations artifact holds %q, want durations.json and shards.txt", paths)
			}
			return
		}
	}
	t.Error("the ci-sharded job uploads no e2e-durations artifact")
}
