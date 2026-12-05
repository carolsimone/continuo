package deploycheck

import (
	"strings"
	"testing"
)

// usesAction reports whether a step runs the action <name> at any version.
func usesAction(s ciStep, name string) bool {
	return strings.HasPrefix(s.Uses, name+"@")
}

// No ci-sharded step writes the GitHub Actions cache: it holds 10 GB per
// repository, and what ci-sharded wrote there would push out the caches
// main's deploy builds read. Images and their build cache go to the GitHub
// Container Registry instead (the images job). An action that caches by
// default is told not to.
func TestCIShardedWritesNoActionsCache(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			step := s.Name
			if step == "" {
				step = s.Uses
			}
			switch {
			case usesAction(s, "actions/cache"), usesAction(s, "actions/cache/save"):
				t.Errorf("job %s, step %q: %s writes the GitHub Actions cache", name, step, s.Uses)
			case usesAction(s, "actions/setup-go") && s.With["cache"] != "false":
				t.Errorf("job %s, step %q: actions/setup-go caches the module and build caches unless it has cache: false", name, step)
			case usesAction(s, "actions/setup-node") && (s.With["package-manager-cache"] != "false" || s.With["cache"] != ""):
				t.Errorf("job %s, step %q: actions/setup-node caches npm unless it has package-manager-cache: false and no cache", name, step)
			case usesAction(s, "docker/setup-buildx-action") && s.With["cache-binary"] != "false":
				t.Errorf("job %s, step %q: docker/setup-buildx-action caches the buildx binary unless it has cache-binary: false", name, step)
			}
			for key, value := range s.With {
				if strings.Contains(value, "type=gha") && (key == "cache-to" || strings.Contains(value, "cache-to")) {
					t.Errorf("job %s, step %q: %s writes a build cache to the GitHub Actions cache: %s", name, step, key, value)
				}
			}
		}
	}
}

// The images job builds every image of docker-bake.hcl's e2e group once per
// run and pushes it to the GitHub Container Registry, and each e2e shard
// pulls the images instead of building them. A pull request from a fork gets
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
	sameRepo := "github.event.pull_request.head.repo.full_name == github.repository"
	pushRule := false
	for _, v := range images.Env {
		pushRule = pushRule || strings.Contains(v, sameRepo)
	}
	if !pushRule {
		t.Errorf("the images job's environment does not decide to push from %q: a fork's pull request has a read-only token", sameRepo)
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
	for key, want := range map[string]string{"targets": "e2e", "push": "true", "source": ".", "provenance": "false"} {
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
	}
	if !needsImages {
		t.Error("the e2e job does not need the images job")
	}
	if got := e2e.Permissions["packages"]; got != "read" {
		t.Errorf("the e2e job's packages permission is %q, want read: it pulls the images job's images", got)
	}
	if !strings.Contains(e2e.Env["SKIP_IMAGE_BUILD"], "needs.images.outputs.tag") {
		t.Errorf("the e2e job's SKIP_IMAGE_BUILD is %q, want it set from needs.images.outputs.tag, so setup.sh builds only when nothing was pushed", e2e.Env["SKIP_IMAGE_BUILD"])
	}
	pulls := false
	for _, s := range e2e.Steps {
		if strings.Contains(s.Run, "scripts/ci-pull-images.sh") {
			pulls = true
			if !strings.Contains(s.If, "needs.images.outputs.tag") {
				t.Errorf("the e2e job's pull step runs on %q, want it to run only when the images job pushed a tag", s.If)
			}
		}
		if s.Uses == "./.github/actions/provide-continuo-base" {
			t.Error("the e2e job provides continuo-base: docker-bake.hcl builds it when a shard builds its own images")
		}
	}
	if !pulls {
		t.Error("the e2e job has no step that runs scripts/ci-pull-images.sh")
	}
}
