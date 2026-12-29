package deploycheck

import (
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// ghaCacheTo matches a build command's --cache-to that names the GitHub
// Actions cache.
var ghaCacheTo = regexp.MustCompile(`--cache-to[= ]\S*type=gha`)

// usesAction reports whether a step runs the action <name> at any version.
func usesAction(s ciStep, name string) bool {
	return strings.HasPrefix(s.Uses, name+"@")
}

// No ci-sharded step writes the GitHub Actions cache: it holds 10 GB per
// repository, and what ci-sharded wrote there would push out the caches
// main's deploy builds read. Images and their build cache go to the GitHub
// Container Registry instead (the images job). An action that caches by
// default is told not to. The rule covers the workflow's steps, the local
// composite actions they use, and the build commands its steps run.
func TestCIShardedWritesNoActionsCache(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	type stepsOf struct {
		where string
		steps []ciStep
	}
	var all []stepsOf
	seen := map[string]bool{}
	for name, job := range wf.Jobs {
		all = append(all, stepsOf{"job " + name, job.Steps})
		for _, s := range job.Steps {
			if strings.HasPrefix(s.Uses, "./") && !seen[s.Uses] {
				seen[s.Uses] = true
				var action struct {
					Runs struct {
						Steps []ciStep `yaml:"steps"`
					} `yaml:"runs"`
				}
				path := strings.Split(strings.TrimPrefix(s.Uses, "./"), "/")
				if err := yaml.Unmarshal([]byte(readRepoFile(t, append(path, "action.yml")...)), &action); err != nil {
					t.Fatalf("parse %s/action.yml: %v", s.Uses, err)
				}
				all = append(all, stepsOf{"action " + s.Uses, action.Runs.Steps})
			}
		}
	}
	for _, group := range all {
		name := group.where
		for _, s := range group.steps {
			step := s.Name
			if step == "" {
				step = s.Uses
			}
			switch {
			case usesAction(s, "actions/cache"), usesAction(s, "actions/cache/save"):
				t.Errorf("%s, step %q: %s writes the GitHub Actions cache", name, step, s.Uses)
			case usesAction(s, "actions/setup-go") && s.With["cache"] != "false":
				t.Errorf("%s, step %q: actions/setup-go caches the module and build caches unless it has cache: false", name, step)
			case usesAction(s, "actions/setup-node") && (s.With["package-manager-cache"] != "false" || s.With["cache"] != ""):
				t.Errorf("%s, step %q: actions/setup-node caches npm unless it has package-manager-cache: false and no cache", name, step)
			case usesAction(s, "docker/setup-buildx-action") && s.With["cache-binary"] != "false":
				t.Errorf("%s, step %q: docker/setup-buildx-action caches the buildx binary unless it has cache-binary: false", name, step)
			}
			for key, value := range s.With {
				if strings.Contains(value, "type=gha") && (key == "cache-to" || strings.Contains(value, "cache-to")) {
					t.Errorf("%s, step %q: %s writes a build cache to the GitHub Actions cache: %s", name, step, key, value)
				}
			}
			if ghaCacheTo.MatchString(s.Run) {
				t.Errorf("%s, step %q: its command writes a build cache to the GitHub Actions cache", name, step)
			}
		}
	}
}

// The images job builds every image of docker-bake.hcl's groups e2e and
// container-tests once per run and pushes it to the GitHub Container Registry,
// and each e2e shard pulls the images it runs instead of building them, the
// first shard its test images too. A pull request from a fork gets
// a read-only token and pushes nothing: its shards build their own images.
func TestCIShardedBuildsTheStackImagesOnce(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	images, ok := wf.Jobs["images"]
	if !ok {
		t.Fatal("ci-sharded.yml has no images job")
	}
	if got := images.Permissions["packages"]; got != "write" {
		t.Errorf("the images job's packages permission is %q, want write: it pushes to the GitHub Container Registry", got)
	}
	for _, out := range []string{"registry", "tag"} {
		if images.Outputs[out] == "" {
			t.Errorf("the images job has no %s output, which the e2e shards pull with", out)
		}
	}
	// A fork's pull request and every run Dependabot starts get a read-only
	// token, so the images job pushes for neither.
	for _, rule := range []string{
		"github.event.pull_request.head.repo.full_name == github.repository",
		"github.actor != 'dependabot[bot]'",
	} {
		if !strings.Contains(images.Env["PUSH"], rule) {
			t.Errorf("the images job's PUSH is %q, want it to require %q: that run's token is read-only", images.Env["PUSH"], rule)
		}
	}

	var bake *ciStep
	for i, s := range images.Steps {
		if usesAction(s, "docker/bake-action") {
			bake = &images.Steps[i]
		}
	}
	if bake == nil {
		t.Fatal("the images job has no docker/bake-action step")
	}
	files := strings.Fields(bake.With["files"])
	if len(files) != 2 || files[0] != "docker-compose.yml" || files[1] != "docker-bake.hcl" {
		t.Errorf("the bake step reads %q, want docker-compose.yml and docker-bake.hcl", files)
	}
	if got := strings.Join(strings.Fields(bake.With["targets"]), " "); got != "e2e container-tests" {
		t.Errorf("the bake step builds the groups %q, want e2e and container-tests: a shard would build what they leave out", got)
	}
	for key, want := range map[string]string{"push": "true", "source": ".", "provenance": "false"} {
		if got := strings.TrimSpace(bake.With[key]); got != want {
			t.Errorf("the bake step's %s is %q, want %q", key, got, want)
		}
	}
	for _, v := range []string{"STACK_REGISTRY", "STACK_TAG", "STACK_CACHE"} {
		if bake.Env[v] == "" {
			t.Errorf("the bake step does not set %s", v)
		}
	}

	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if name != "images" && usesAction(s, "docker/bake-action") {
				t.Errorf("job %s builds with docker/bake-action: only the images job builds the stack's images", name)
			}
		}
	}

	e2e := wf.Jobs["e2e"]
	needsImages := false
	for _, n := range e2e.Needs {
		needsImages = needsImages || n == "images"
		if n == "expire-images" {
			t.Error("the e2e job needs expire-images: a failed expiry would stop every shard")
		}
	}
	if !needsImages {
		t.Error("the e2e job does not need the images job")
	}
	if got := e2e.Permissions["packages"]; got != "read" {
		t.Errorf("the e2e job's packages permission is %q, want read: it pulls the images job's images", got)
	}
	// setup.sh pulls the images while the kind cluster is created; with no
	// registry (a fork's pull request) it builds them.
	for v, out := range map[string]string{"STACK_PULL_REGISTRY": "needs.images.outputs.registry", "STACK_PULL_TAG": "needs.images.outputs.tag"} {
		if !strings.Contains(e2e.Env[v], out) {
			t.Errorf("the e2e job's %s is %q, want it set from %s", v, e2e.Env[v], out)
		}
	}
	pulls := false
	for _, s := range e2e.Steps {
		if usesAction(s, "docker/login-action") {
			pulls = true
			if !strings.Contains(s.If, "needs.images.outputs.tag") {
				t.Errorf("the e2e job logs in to the registry on %q, want it only when the images job pushed a tag", s.If)
			}
		}
		if s.Uses == "./.github/actions/provide-continuo-base" {
			t.Error("the e2e job provides continuo-base: docker-bake.hcl builds it when a shard builds its own images")
		}
	}
	if !pulls {
		t.Error("the e2e job does not log in to the registry it pulls from")
	}

	expire, ok := wf.Jobs["expire-images"]
	if !ok {
		t.Fatal("ci-sharded.yml has no expire-images job")
	}
	if got := expire.Permissions["packages"]; got != "write" {
		t.Errorf("the expire-images job's packages permission is %q, want write: it deletes package versions", got)
	}
	runsExpiry := false
	for _, s := range expire.Steps {
		if strings.Contains(s.Run, "scripts/ci-expire-images.sh") {
			runsExpiry = true
			if !strings.Contains(s.If, "needs.images.outputs.tag") {
				t.Errorf("the expire-images step runs on %q, want it only when the images job pushed", s.If)
			}
		}
	}
	if !runsExpiry {
		t.Error("the expire-images job does not run scripts/ci-expire-images.sh")
	}
}
