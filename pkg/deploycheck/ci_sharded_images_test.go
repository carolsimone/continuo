package deploycheck

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// ghaCacheTo matches a build command's --cache-to that names the GitHub
// Actions cache.
var ghaCacheTo = regexp.MustCompile(`--cache-to[= ]\S*type=gha`)

// pushImagesScript is the script every image is built and pushed to the GitHub
// Container Registry with. It pushes an image again when the registry does not
// know a layer yet, which docker/bake-action and docker/build-push-action do
// not.
const pushImagesScript = "scripts/ci-push-images.sh"

// pushImageAction is the local action that builds one image and pushes it with
// pushImagesScript.
const pushImageAction = "./.github/actions/push-image"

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
		if strings.Contains(s.Run, pushImagesScript) {
			bake = &images.Steps[i]
		}
	}
	if bake == nil {
		t.Fatalf("the images job has no step that runs %s", pushImagesScript)
	}
	command := strings.Join(strings.Fields(bake.Run), " ")
	if !strings.Contains(command, pushImagesScript+" bake ") || !strings.Contains(command, "--file docker-compose.yml --file docker-bake.hcl ") {
		t.Errorf("the bake step runs %q, want it to bake docker-compose.yml and docker-bake.hcl", command)
	}
	if !strings.HasSuffix(command, " --provenance false --push e2e container-tests") {
		t.Errorf("the bake step runs %q, want it to push the groups e2e and container-tests with no provenance: a shard would build what they leave out", command)
	}
	for _, v := range []string{"STACK_REGISTRY", "STACK_TAG", "STACK_CACHE"} {
		if bake.Env[v] == "" {
			t.Errorf("the bake step does not set %s", v)
		}
	}
	if cache := bake.Env["STACK_CACHE"]; !strings.Contains(cache, "runner.arch == 'X64' && ") || !strings.HasSuffix(cache, " || '' }}") {
		t.Errorf("the bake step's STACK_CACHE is %q, want it empty but on x86: the cache holds one machine type's layers, and a release's run on arm64 would replace the ones pull requests reuse", cache)
	}

	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			if name != "images" && (strings.Contains(s.Run, pushImagesScript) || usesAction(s, "docker/bake-action")) {
				t.Errorf("job %s builds with docker buildx bake: only the images job builds the stack's images", name)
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

// installModes returns the modes of a workflow's install job, which installs
// the chart once for each.
func installModes(t *testing.T, name string, wf ciWorkflow) []string {
	t.Helper()
	job, ok := wf.Jobs["install"]
	if !ok {
		t.Fatalf("%s has no install job", name)
	}
	modes := slices.Clone(job.Strategy.Matrix.Mode)
	if len(modes) == 0 {
		t.Fatalf("%s's install job has no mode in its matrix", name)
	}
	slices.Sort(modes)
	return modes
}

// ci-sharded's install job installs the chart on the images of its own run, so
// a change in shared code is tested in every image that holds it: it pulls the
// images job's images (or builds its own, when that job pushed none), loads
// them into kind and only then installs, in the modes a release is tested in.
// The images' tag names the run, so no registry holds it, and an image that was
// not loaded fails the install instead of being pulled from another build, as
// one tagged latest would.
func TestCIShardedInstallsTheChartOnTheRunsImages(t *testing.T) {
	wf := readCIShardedWorkflow(t)
	modes := installModes(t, "ci-sharded.yml", wf)
	install := wf.Jobs["install"]
	if !slices.Contains(install.Needs, "images") {
		t.Error("the install job does not need the images job")
	}
	if got := install.Permissions["packages"]; got != "read" {
		t.Errorf("the install job's packages permission is %q, want read: it pulls the images job's images", got)
	}
	for v, out := range map[string]string{"STACK_PULL_REGISTRY": "needs.images.outputs.registry", "STACK_PULL_TAG": "needs.images.outputs.tag"} {
		if !strings.Contains(install.Env[v], out) {
			t.Errorf("the install job's %s is %q, want it set from %s", v, install.Env[v], out)
		}
	}
	if tag := install.Env["TAG"]; !strings.Contains(tag, "github.run_id") {
		t.Errorf("the install job's TAG is %q, want it to name the run (github.run_id): a tag a registry holds would let the cluster pull an image of another build", tag)
	}

	loadStep, installStep := -1, -1
	for i, s := range install.Steps {
		if strings.Contains(s.Run, "scripts/install-test/load-chart-images.sh") {
			loadStep = i
		}
		if strings.Contains(s.Run, "scripts/install-test/run.sh") {
			installStep = i
			if !strings.Contains(s.Run, `"$TAG"`) {
				t.Errorf("the install job runs %q, want run.sh to install the images at $TAG, the tag load-chart-images.sh loads them under", s.Run)
			}
		}
	}
	if loadStep == -1 || installStep == -1 || loadStep > installStep {
		t.Errorf("the install job loads the images at step %d and installs the chart at step %d (-1: no such step), want both, the images first", loadStep, installStep)
	}

	var release ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "install-test.yml")), &release); err != nil {
		t.Fatalf("parse install-test.yml: %v", err)
	}
	if want := installModes(t, "install-test.yml", release); !slices.Equal(modes, want) {
		t.Errorf("ci-sharded installs the chart in the modes %q, but a release is tested in %q (install-test.yml)", modes, want)
	}
	if got := release.Jobs["install"].If; !strings.Contains(got, "inputs.image_tag") {
		t.Errorf("install-test.yml's install job runs if %q, want it only with inputs.image_tag: on a pull request it would install the images main published", got)
	}
}

// deploy.yml builds each image from its matrix entry's Dockerfile and folder
// alone. scripts/check-stack-images.sh holds the images the install test runs
// to those entries and reads nothing else of deploy.yml, so a build argument its
// build step set for every image would go unseen: the released images would
// differ from the tested ones. scripts/deploy/push-image_test.sh holds the
// rest of the build command, which stops at no stage.
func TestDeployBuildsAnImageFromItsMatrixEntryAlone(t *testing.T) {
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "deploy.yml")), &wf); err != nil {
		t.Fatalf("parse deploy.yml: %v", err)
	}
	builds := 0
	for _, s := range wf.Jobs["build-publish"].Steps {
		if s.Uses != pushImageAction {
			continue
		}
		builds++
		for key, want := range map[string]string{"context": "${{ matrix.context }}", "file": "${{ matrix.dockerfile }}"} {
			if got := s.With[key]; got != want {
				t.Errorf("deploy.yml's build step sets %s to %q, want %q", key, got, want)
			}
		}
		for line := range strings.Lines(s.With["build-args"]) {
			line = strings.TrimSpace(line)
			if line != "" && line != "${{ matrix.build_args }}" && !strings.HasPrefix(line, "BASE_IMAGE=") {
				t.Errorf("deploy.yml's build step passes %q to every image, want BASE_IMAGE alone: the install test's images are built without it", line)
			}
		}
	}
	if builds != 1 {
		t.Errorf("deploy.yml's build-publish job has %d steps that use %s, want one", builds, pushImageAction)
	}
}
