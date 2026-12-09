package e2e

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/require"
)

// jobImagesFile is the record of every image a Job runs in kind, as the local
// registry holds it. scripts/setup.sh and tests/e2e/provision-k8s-test-env.sh
// write it into the bind-mounted tests/e2e folder (push_job_images in
// scripts/lib/registry.sh): one line per image, the source image, the image by
// tag and the image by digest, after comment lines that start with #.
const jobImagesFile = ".image-digests"

// jobImage is one image a Job runs in kind, named by tag and by digest.
type jobImage struct {
	ByTag    string // localhost:5001/<repository>:<tag>
	ByDigest string // localhost:5001/<repository>@sha256:<hex>
}

// Digest returns the image's digest, sha256:<hex>: ByDigest after its "@".
func (i jobImage) Digest() string {
	_, digest, _ := strings.Cut(i.ByDigest, "@")
	return digest
}

// recordedJobImages reads the record, keyed by each image's source; a
// malformed line fails the test.
func recordedJobImages(t *testing.T) map[string]jobImage {
	t.Helper()
	b, err := os.ReadFile(jobImagesFile)
	require.NoError(t, err, "read %s: scripts/setup.sh or tests/e2e/provision-k8s-test-env.sh writes it", jobImagesFile)
	images := map[string]jobImage{}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		require.Len(t, fields, 3, "malformed line %q in %s", line, jobImagesFile)
		images[fields[0]] = jobImage{ByTag: fields[1], ByDigest: fields[2]}
	}
	return images
}

// recordedJobImageByTag returns the record of the image the registry names
// byTag, such as localhost:5001/continuo-e2e-py-probe:<tag>; ok is false when
// the record holds no image of that name.
func recordedJobImageByTag(t *testing.T, byTag string) (jobImage, bool) {
	t.Helper()
	for _, image := range recordedJobImages(t) {
		if image.ByTag == byTag {
			return image, true
		}
	}
	return jobImage{}, false
}

// recordedJobImage returns the registry's names of the local image source,
// such as service-1:<tag> or continuo-e2e-py-probe:latest.
func recordedJobImage(t *testing.T, source string) jobImage {
	t.Helper()
	image, ok := recordedJobImages(t)[source]
	if !ok {
		require.FailNowf(t, "image not recorded", "%s records no image %s: run tests/e2e/provision-k8s-test-env.sh", jobImagesFile, source)
	}
	return image
}

// pyFixtureSource is the local image of the python e2e fixture's domain image
// (the probe target of fixtures/py-probe), as the record names its source.
const pyFixtureSource = "continuo-e2e-py-probe:latest"

// pyFixtureImage is the python e2e fixture's domain image, as a release names
// it in image_tag. It carries a tag of its content, so no kind node runs an
// older image under it.
func pyFixtureImage(t *testing.T) string {
	t.Helper()
	return recordedJobImage(t, pyFixtureSource).ByTag
}

// pyMismatchImage is the py-probe fixture's mismatch target, which bakes a
// py_mismatch contract that differs from the one its release carries.
func pyMismatchImage(t *testing.T) string {
	t.Helper()
	return recordedJobImage(t, "continuo-e2e-py-probe:mismatch").ByTag
}

// namedUserImage is the fixtures/named-user image, whose user is the name
// "continuo", never a number, as a release names it in image_tag. It carries a
// tag of its content, like the other python fixture images.
func namedUserImage(t *testing.T) string {
	t.Helper()
	return recordedJobImage(t, "continuo-e2e-named-user:latest").ByTag
}

// assertJobRunsImage requires that the Job the label selector names (the
// newest when several match) runs its container of the name given (a main or
// an init container) from image.
func assertJobRunsImage(t *testing.T, ctx context.Context, selector, container, image string) {
	t.Helper()
	jobs, err := getK8sJobs(ctx, selector)
	require.NoError(t, err, "list the Jobs labelled %s", selector)
	require.NotEmpty(t, jobs.Items, "no Job is labelled %s", selector)
	job := jobs.Items[0]
	for _, j := range jobs.Items[1:] {
		if j.Metadata.CreationTimestamp.After(job.Metadata.CreationTimestamp) {
			job = j
		}
	}
	spec := job.Spec.Template.Spec
	for _, c := range spec.Containers {
		if c.Name == container {
			require.Equal(t, image, c.Image, "Job %s runs container %s", job.Metadata.Name, container)
			t.Logf("✅ Job %s runs %s from %s", job.Metadata.Name, container, c.Image)
			return
		}
	}
	for _, c := range spec.InitContainers {
		if c.Name == container {
			require.Equal(t, image, c.Image, "Job %s runs init container %s", job.Metadata.Name, container)
			t.Logf("✅ Job %s runs %s from %s", job.Metadata.Name, container, c.Image)
			return
		}
	}
	require.FailNowf(t, "container missing", "Job %s has no container %s", job.Metadata.Name, container)
}

// assertJobRanOnTheWorker requires that the Job the label selector names (the
// newest when several match) is one the worker created, which carries the
// worker's label, not one execution-controller created itself.
func assertJobRanOnTheWorker(t *testing.T, ctx context.Context, selector string) {
	t.Helper()
	jobs, err := getK8sJobs(ctx, selector)
	require.NoError(t, err, "list the Jobs labelled %s", selector)
	require.NotEmpty(t, jobs.Items, "no Job is labelled %s", selector)
	job := jobs.Items[0]
	for _, j := range jobs.Items[1:] {
		if j.Metadata.CreationTimestamp.After(job.Metadata.CreationTimestamp) {
			job = j
		}
	}
	require.Equal(t, "worker", job.Metadata.Labels[recipe.WorkerLabel], "Job %s was created by the worker", job.Metadata.Name)
	t.Logf("✅ Job %s ran through the worker", job.Metadata.Name)
}
