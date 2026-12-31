package deploycheck

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// workflowPush matches a command of a run step that pushes an image: docker
// push, or a buildx build or bake with --push or a registry output.
var workflowPush = regexp.MustCompile(`docker (image )?push\b|buildx (build|bake)\b[^;&|]*(--push\b|type=registry|push=true)`)

// pushesAnImage reports whether a step pushes an image it built, by an action
// of docker's or by a command of its own.
func pushesAnImage(s ciStep) bool {
	if usesAction(s, "docker/build-push-action") || usesAction(s, "docker/bake-action") {
		return !slices.Contains([]string{"", "false"}, s.With["push"]) ||
			strings.Contains(s.With["outputs"], "type=registry") || strings.Contains(s.With["outputs"], "push=true")
	}
	return workflowPush.MatchString(strings.ReplaceAll(s.Run, "\\\n", " "))
}

// signsInToGHCR reports whether a job signs in to the GitHub Container
// Registry, without which it cannot push there.
func signsInToGHCR(steps []ciStep) bool {
	return slices.ContainsFunc(steps, func(s ciStep) bool {
		return usesAction(s, "docker/login-action") && s.With["registry"] == "ghcr.io"
	})
}

// ghcr.io can refuse a push for a layer it has just accepted, and docker's own
// actions and commands then fail the job. scripts/ci-push-images.sh pushes the
// image again, so every job that signs in to ghcr.io builds and pushes with it:
// by the action push-image or by the script itself. A copy of an image that is
// already there (buildx imagetools create) builds nothing and is not covered.
func TestNoWorkflowPushesAnImageToGHCRPastTheScript(t *testing.T) {
	dir := filepath.Join(repoRoot(t), ".github", "workflows")
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	pushers := map[string]int{}
	for _, file := range files {
		var wf ciWorkflow
		if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", file.Name())), &wf); err != nil {
			t.Fatalf("parse %s: %v", file.Name(), err)
		}
		for name, job := range wf.Jobs {
			if !signsInToGHCR(job.Steps) {
				continue
			}
			for _, s := range job.Steps {
				if pushesAnImage(s) {
					t.Errorf("%s, job %s, step %q pushes an image to ghcr.io itself: use %s or %s, which push again when the registry does not know a layer yet", file.Name(), name, s.Name, pushImageAction, pushImagesScript)
				}
				if s.Uses == pushImageAction || strings.Contains(s.Run, pushImagesScript) {
					pushers[file.Name()+"/"+name]++
				}
			}
		}
	}
	// The jobs that push today: without them the check above would pass on a
	// sign-in or a step it cannot read.
	for _, job := range []string{"ci-sharded.yml/images", "deploy.yml/build-base", "deploy.yml/build-publish", "publish-base.yml/publish"} {
		if pushers[job] != 1 {
			t.Errorf("%s has %d steps that push with %s or %s, want one", job, pushers[job], pushImageAction, pushImagesScript)
		}
	}
}

// The check above rests on what counts as a push of a built image.
func TestPushesAnImage(t *testing.T) {
	for name, tc := range map[string]struct {
		step ciStep
		want bool
	}{
		"build-push-action that pushes":          {ciStep{Uses: "docker/build-push-action@v7", With: map[string]string{"push": "true"}}, true},
		"build-push-action that pushes by an if": {ciStep{Uses: "docker/build-push-action@v7", With: map[string]string{"push": "${{ github.ref == 'refs/heads/main' }}"}}, true},
		"build-push-action with a registry output": {
			ciStep{Uses: "docker/build-push-action@v7", With: map[string]string{"outputs": "type=image,push=true"}}, true},
		"bake-action that pushes":             {ciStep{Uses: "docker/bake-action@v7", With: map[string]string{"push": "true"}}, true},
		"build-push-action that only builds":  {ciStep{Uses: "docker/build-push-action@v7", With: map[string]string{"push": "false"}}, false},
		"docker push":                         {ciStep{Run: "docker tag a ghcr.io/o/a\ndocker push ghcr.io/o/a"}, true},
		"buildx build over two lines":         {ciStep{Run: "docker buildx build \\\n  --tag ghcr.io/o/a --push ."}, true},
		"buildx build that loads":             {ciStep{Run: "docker buildx build --load ."}, false},
		"the script":                          {ciStep{Run: "bash scripts/ci-push-images.sh bake --push e2e"}, false},
		"a copy of an image already there":    {ciStep{Run: "docker buildx imagetools create -t a:b a:latest"}, false},
		"the read of an image after its push": {ciStep{Run: "bash scripts/deploy/read-pushed-image.sh platforms a:b"}, false},
	} {
		if got := pushesAnImage(tc.step); got != tc.want {
			t.Errorf("%s: pushes an image: %v, want %v", name, got, tc.want)
		}
	}
}

// stepNamed returns the first step with that name, and its place in the job.
func stepNamed(t *testing.T, steps []ciStep, name string) (int, ciStep) {
	t.Helper()
	i := slices.IndexFunc(steps, func(s ciStep) bool { return s.Name == name })
	if i < 0 {
		t.Fatalf("no step is named %q", name)
	}
	return i, steps[i]
}

// For a short time after a push the registry can answer that it does not find
// the image. So deploy.yml reads what it has just pushed only through
// read-pushed-image.sh, which asks again: build-base ends once :v1 names the
// new base image and all of it can be pulled, and build-publish checks the
// platforms and pulls the other architecture's variant with it. The program of
// that variant then runs once, on the pulled image, so one that does not run
// fails the job at once.
func TestDeployReadsAPushedImageUntilTheRegistryFindsIt(t *testing.T) {
	const readScript = "scripts/deploy/read-pushed-image.sh"
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "deploy.yml")), &wf); err != nil {
		t.Fatalf("parse deploy.yml: %v", err)
	}

	base := wf.Jobs["build-base"].Steps
	push := slices.IndexFunc(base, func(s ciStep) bool { return s.Uses == pushImageAction })
	wait, waitStep := stepNamed(t, base, "Wait until every job can build on the pushed continuo-base")
	if want := readScript + ` whole "${BASE_IMAGE}:v1" "${DIGEST}"`; !strings.Contains(waitStep.Run, want) {
		t.Errorf("build-base waits with %q, want %q", waitStep.Run, want)
	}
	if push >= 0 {
		if got, want := waitStep.Env["DIGEST"], "${{ steps."+base[push].ID+".outputs.digest }}"; base[push].ID == "" || got != want {
			t.Errorf("build-base waits for the digest %q, want %q, the push's own: on a re-run the tag of the commit can still name the first try's image", got, want)
		}
	}
	if push < 0 || wait != len(base)-1 || push > wait {
		t.Errorf("build-base pushes at step %d and waits at step %d of %d, want the wait last, after the push: build-publish starts when the job ends", push, wait, len(base))
	}

	publish := wf.Jobs["build-publish"].Steps
	const image = `"${IMAGE_REPO}:${GITHUB_SHA}"`
	for _, name := range []string{"Reuse latest image when its source is unchanged", "Assert the published image is multi-arch"} {
		if _, s := stepNamed(t, publish, name); !strings.Contains(s.Run, readScript+" platforms "+image) {
			t.Errorf("build-publish's step %q does not check the platforms with %s", name, readScript)
		}
	}
	_, smoke := stepNamed(t, publish, "Smoke-run the non-native variant")
	pull := strings.Index(smoke.Run, readScript+" pull "+image+` "linux/${SMOKE_ARCH}"`)
	if run := strings.Index(smoke.Run, "docker run "); pull < 0 || run < pull {
		t.Error("the smoke step does not pull the variant with " + readScript + " before it runs it")
	}
	if runs, local := strings.Count(smoke.Run, "docker run "), strings.Count(smoke.Run, "docker run --rm --pull never "); runs != local {
		t.Errorf("%d of the smoke step's %d docker run commands have --pull never, want all: another would ask the registry again, once", local, runs)
	}
	for _, s := range publish {
		if strings.Contains(s.Run, "imagetools inspect "+image) {
			t.Errorf("step %q reads the pushed image itself, want it to use %s", s.Name, readScript)
		}
	}
}

// A run of deploy.yml started with force_publish publishes images and never
// deploys. The wait for dev knows it by its title alone, since GitHub's list of
// runs does not tell a run's inputs, so the workflow and the script name the
// same title.
func TestAPublishOnlyRunHasTheTitleTheWaitForDevLeavesOut(t *testing.T) {
	const title = "publish images, no deploy"
	var wf struct {
		RunName string `yaml:"run-name"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "deploy.yml")), &wf); err != nil {
		t.Fatalf("parse deploy.yml: %v", err)
	}
	if want := "${{ inputs.force_publish && '" + title + "' || '' }}"; wf.RunName != want {
		t.Errorf("deploy.yml's run-name is %q, want %q", wf.RunName, want)
	}
	if script := readRepoFile(t, "scripts", "wait-for-dev-deploy.sh"); !strings.Contains(script, `select(.displayTitle != "`+title+`")`) {
		t.Errorf("scripts/wait-for-dev-deploy.sh does not leave out the runs titled %q", title)
	}
}
