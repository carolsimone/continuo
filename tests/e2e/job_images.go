package e2e

import (
	"os"
	"strings"
	"testing"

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

// recordedJobImage returns the registry's names of the local image source,
// such as service-1:<tag> or continuo-e2e-py-probe:latest.
func recordedJobImage(t *testing.T, source string) jobImage {
	t.Helper()
	b, err := os.ReadFile(jobImagesFile)
	require.NoError(t, err, "read %s: scripts/setup.sh or tests/e2e/provision-k8s-test-env.sh writes it", jobImagesFile)
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		require.Len(t, fields, 3, "malformed line %q in %s", line, jobImagesFile)
		if fields[0] == source {
			return jobImage{ByTag: fields[1], ByDigest: fields[2]}
		}
	}
	require.FailNowf(t, "image not recorded", "%s records no image %s: run tests/e2e/provision-k8s-test-env.sh", jobImagesFile, source)
	return jobImage{}
}

// pyFixtureImage is the python e2e fixture's domain image (the probe target of
// fixtures/py-probe), as a release names it in image_tag. It carries a tag of
// its content, so no kind node runs an older image under it.
func pyFixtureImage(t *testing.T) string {
	t.Helper()
	return recordedJobImage(t, "continuo-e2e-py-probe:latest").ByTag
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
