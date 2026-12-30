package rules_test

import (
	"path/filepath"
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// digest is a well-formed sha256 digest.
const digest = "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"

// limited are rules that allow the images of ghcr.io/acme and of the registry
// registry.acme.com, deadlines of up to an hour, and the project sales its
// warehouse login and the API Secret continuo-api-fx, and nothing else.
var limited = rules.Rules{AllowedImages: []string{"ghcr.io/acme", "registry.acme.com"}, MaxDeadlineSeconds: 3600,
	SecretRoles: secretroles.Map{"sales": {
		Roles:      map[pkgmodel.SecretRole]secretroles.Mapping{pkgmodel.SecretRoleWarehouse: {Secret: "warehouse-sales"}},
		APISecrets: []string{"continuo-api-fx"},
	}}}

// task is a one-container recipe whose image is image and whose Job may run
// for deadline seconds. Its container carries the warehouse role and runs
// dbt without mask, so the tests of the rules before masking check it with
// checkBeforeMask.
func task(image string, deadline uint32) recipe.Recipe {
	return recipe.Recipe{Version: recipe.Version,
		Job: recipe.Job{Name: "prod-sales-fct-orders", Kind: recipe.KindTask, Project: project, StartTimeoutSeconds: 900, DeadlineSeconds: deadline},
		Containers: []recipe.Container{{Name: "dbt-job", Image: image, Command: []string{"dbt", "run"},
			Roles: []recipe.Role{warehouseRole}, Profile: recipe.ProfileBase}}}
}

// checkBeforeMask is rs.Check of r with masking left out: a mask_missing
// refusal, the last rule Check applies, counts as none.
func checkBeforeMask(rs rules.Rules, r recipe.Recipe) (rules.Refusal, bool) {
	refusal, refused := rs.Check(r, pkgmodel.MaxJobSizes{})
	if refused && refusal.Rule == pkgmodel.WorkerRefusalMaskMissing {
		return rules.Refusal{}, false
	}
	return refusal, refused
}

// An image named by a tag, or by no tag and no digest, or by a digest that is
// not a sha256 digest, could be moved to other content: the recipe is refused
// with image_without_digest, naming the container and the image.
func TestAnImageWithoutADigestIsRefused(t *testing.T) {
	for _, image := range []string{
		"ghcr.io/acme/sales:v1",
		"ghcr.io/acme/sales",
		"ghcr.io/acme/sales@sha256:4be1",
		"ghcr.io/acme/sales@md5:4be1c0ffee4be1c0ffee4be1c0ffee4b",
		"ghcr.io/acme/sales@sha256:4BE1C0FFEE4BE1C0FFEE4BE1C0FFEE4BE1C0FFEE4BE1C0FFEE4BE1C0FFEE4BE1",
	} {
		refusal, refused := checkBeforeMask(limited, task(image, 3600))
		require.True(t, refused, image)
		assert.Equal(t, pkgmodel.WorkerRefusalImageWithoutDigest, refusal.Rule, image)
		assert.Equal(t, "container dbt-job runs the image "+image+", which names no sha256 digest", refusal.Text, image)
	}
	for _, image := range []string{"ghcr.io/acme/sales@" + digest, "ghcr.io/acme/sales:v1@" + digest} {
		refusal, refused := checkBeforeMask(limited, task(image, 3600))
		assert.False(t, refused, "%s: %s", image, refusal.Text)
	}
}

// An image passes only when its repository lies under an allowed one, at a
// path boundary and on the same registry host and port. A name with no
// registry is a Docker Hub name, docker.io/library/<name> for a single word,
// and an allowed entry is read the same way.
func TestAnImageOutsideTheAllowedRepositoriesIsRefused(t *testing.T) {
	for image, allowed := range map[string]bool{
		"ghcr.io/acme/sales@" + digest:                 true,
		"ghcr.io/acme/team/sales:v2@" + digest:         true,
		"registry.acme.com/sales@" + digest:            true,
		"ghcr.io/acmeevil/sales@" + digest:             false,
		"ghcr.io/sales@" + digest:                      false,
		"registry.acme.com:5000/sales@" + digest:       false,
		"registry.acme.com.evil.io/sales@" + digest:    false,
		"acme/sales@" + digest:                         false,
		"docker.io/ghcr.io/acme/sales@" + digest:       false,
		"localhost:5001/ghcr.io/acme/sales@" + digest:  false,
		"index.docker.io/library/sales@" + digest:      false,
		"registry.acme.com/../ghcr.io/sales@" + digest: false,
	} {
		refusal, refused := checkBeforeMask(limited, task(image, 3600))
		if allowed {
			assert.False(t, refused, "%s: %s", image, refusal.Text)
			continue
		}
		require.True(t, refused, image)
		assert.Equal(t, pkgmodel.WorkerRefusalImageNotAllowed, refusal.Rule, image)
		assert.Equal(t, "container dbt-job runs the image "+image+
			", which is under none of the repositories the worker allows (WORKER_ALLOWED_IMAGES)", refusal.Text, image)
	}

	hub := rules.Rules{AllowedImages: []string{"acme", "sales"}, MaxDeadlineSeconds: 3600, SecretRoles: limited.SecretRoles}
	for image, allowed := range map[string]bool{
		"acme/sales@" + digest:                    true,
		"docker.io/acme/sales@" + digest:          true,
		"sales@" + digest:                         false,
		"docker.io/library/sales@" + digest:       false,
		"localhost:5001/acme/sales@" + digest:     false,
		"docker.io/acmeevil/sales:v1@" + digest:   false,
		"docker.io/library/sales/extra@" + digest: false,
	} {
		_, refused := checkBeforeMask(hub, task(image, 3600))
		assert.Equal(t, !allowed, refused, image)
	}
	library := rules.Rules{AllowedImages: []string{"docker.io/library"}, MaxDeadlineSeconds: 3600, SecretRoles: limited.SecretRoles}
	_, refused := checkBeforeMask(library, task("sales@"+digest, 3600))
	assert.False(t, refused, "a single-word name is docker.io/library/<name>")
}

// A Job may run no longer than the worker's maximum: a deadline one second
// over it is refused with deadline_over_cap, one at it passes.
func TestADeadlineOverTheWorkersMaximumIsRefused(t *testing.T) {
	refusal, refused := checkBeforeMask(limited, task("ghcr.io/acme/sales@"+digest, 3601))
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalDeadlineOverCap, refusal.Rule)
	assert.Equal(t, "the Job's deadline of 3601 seconds is over the worker's maximum (WORKER_MAX_DEADLINE_SECONDS)", refusal.Text)

	refusal, refused = checkBeforeMask(limited, task("ghcr.io/acme/sales@"+digest, 3600))
	assert.False(t, refused, refusal.Text)
}

// What a team's node asks for may not be over the maximum of the recipe's own
// project: a Job over it is refused with job_size_over_maximum, naming the
// project, both sizes and the setting an admin raises, and one at it passes. A
// Job whose node asks for nothing is never over it, whatever its size group's
// size.
func TestANodeThatAsksForMoreThanItsProjectsMaximumIsRefused(t *testing.T) {
	most := pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000},
		Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}
	asking := func(memory, cpu int64) recipe.Recipe {
		r := task("ghcr.io/acme/sales@"+digest, 60)
		r.Containers[0].Roles = nil
		r.Job.Asked = pkgmodel.JobAmounts{MemoryBytes: memory, CPUMillicores: cpu}
		return r
	}
	for name, c := range map[string]struct {
		memory, cpu int64
		text        string
	}{
		"memory": {32 << 30, 0,
			"the node asks for 32Gi of memory, the maximum for project sales is 8Gi; an admin can raise it (worker.maxJobSize)"},
		"CPU": {0, 4001,
			"the node asks for 4001m of CPU, the maximum for project sales is 4; an admin can raise it (worker.maxJobSize)"},
	} {
		refusal, refused := limited.Check(asking(c.memory, c.cpu), most)
		require.True(t, refused, name)
		assert.Equal(t, pkgmodel.WorkerRefusalJobSizeOverMaximum, refusal.Rule, name)
		assert.Equal(t, c.text, refusal.Text, name)
	}

	ml := asking(32<<30, 0)
	ml.Job.Project = "ml"
	for name, r := range map[string]recipe.Recipe{"at the maximum": asking(8<<30, 4000), "nothing asked for": asking(0, 0), "a project with its own maximum": ml} {
		refusal, refused := limited.Check(r, most)
		assert.False(t, refused, "%s: %s", name, refusal.Text)
	}
}

// A container's role must map to a Secret for the recipe's project: a role
// the project does not map, a project the settings do not name, and an API
// Secret the project may not use are refused with unknown_secret_role,
// naming the container, the role and the project. There is no default login.
func TestARoleTheProjectDoesNotMapIsRefused(t *testing.T) {
	image := "ghcr.io/acme/sales@" + digest
	for name, c := range map[string]struct {
		change func(*recipe.Recipe)
		text   string
	}{
		"a role the project does not map": {func(r *recipe.Recipe) {
			r.Containers[0].Roles = []recipe.Role{{Name: pkgmodel.SecretRoleWarehouseVerify}}
		}, "container dbt-job names the role warehouse_verify, which the worker's settings (WORKER_SECRET_ROLES) map to no Secret for the project sales"},
		"a project the settings do not name": {func(r *recipe.Recipe) { r.Job.Project = "finance" },
			"container dbt-job names the role warehouse, which the worker's settings (WORKER_SECRET_ROLES) map to no Secret for the project finance"},
		"an API Secret the project may not use": {func(r *recipe.Recipe) {
			r.Containers[0].Roles = append([]recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-github"}}, r.Containers[0].Roles...)
		}, "container dbt-job names the role api_secret continuo-api-github, which the worker's settings (WORKER_SECRET_ROLES) map to no Secret for the project sales"},
	} {
		t.Run(name, func(t *testing.T) {
			r := task(image, 60)
			c.change(&r)
			refusal, refused := limited.Check(r, pkgmodel.MaxJobSizes{})
			require.True(t, refused)
			assert.Equal(t, pkgmodel.WorkerRefusalUnknownSecretRole, refusal.Rule)
			assert.Equal(t, c.text, refusal.Text)
		})
	}

	r := task(image, 60)
	r.Containers[0].Roles = append([]recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-fx"}}, r.Containers[0].Roles...)
	refusal, refused := checkBeforeMask(limited, r)
	assert.False(t, refused, "an API Secret the project may use, and its login: %s", refusal.Text)

	r = task(image, 60)
	r.Job.Project, r.Containers[0].Roles = "", nil
	refusal, refused = checkBeforeMask(limited, r)
	assert.False(t, refused, "a Job whose containers name no role needs no mapping: %s", refusal.Text)
}

// The rules are checked in one order, and the first rule a recipe breaks
// names its refusal: the digest, then the repository, then the deadline, then
// the size its node asks for, then the secret roles, then the shared folders.
func TestTheFirstRuleARecipeBreaksNamesItsRefusal(t *testing.T) {
	both := task("ghcr.io/acmeevil/sales:v1", 9999)
	refusal, _ := limited.Check(both, pkgmodel.MaxJobSizes{})
	assert.Equal(t, pkgmodel.WorkerRefusalImageWithoutDigest, refusal.Rule)

	refusal, _ = checkBeforeMask(limited, task("ghcr.io/acmeevil/sales@"+digest, 9999))
	assert.Equal(t, pkgmodel.WorkerRefusalImageNotAllowed, refusal.Rule)

	folders := withPrep(dbtTask())
	folders.Job.DeadlineSeconds = 9999
	folders.Job.Asked = pkgmodel.JobAmounts{MemoryBytes: 2 << 30}
	open := rules.Rules{AllowedImages: []string{"acme", "ghcr.io/carolsimone"}, MaxDeadlineSeconds: 3600}
	most := pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{MemoryBytes: 1 << 30}}
	refusal, _ = open.Check(folders, most)
	assert.Equal(t, pkgmodel.WorkerRefusalDeadlineOverCap, refusal.Rule)

	folders.Job.DeadlineSeconds = 3600
	refusal, _ = open.Check(folders, most)
	assert.Equal(t, pkgmodel.WorkerRefusalJobSizeOverMaximum, refusal.Rule)

	folders.Job.Asked = pkgmodel.JobAmounts{}
	refusal, _ = open.Check(folders, most)
	assert.Equal(t, pkgmodel.WorkerRefusalUnknownSecretRole, refusal.Rule)

	open.SecretRoles = limited.SecretRoles
	refusal, _ = open.Check(folders, pkgmodel.MaxJobSizes{})
	assert.Equal(t, pkgmodel.WorkerRefusalFolderRefused, refusal.Rule)
}

// Rules with no allowed repository, no maximum deadline and no secret roles
// allow nothing, so a worker given no settings refuses every recipe rather
// than run any.
func TestTheZeroRulesRefuseEveryRecipe(t *testing.T) {
	refusal, refused := rules.Rules{}.Check(task("ghcr.io/acme/sales@"+digest, 60), pkgmodel.MaxJobSizes{})
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalImageNotAllowed, refusal.Rule)

	refusal, refused = rules.Rules{AllowedImages: []string{"ghcr.io/acme"}}.Check(task("ghcr.io/acme/sales@"+digest, 60), pkgmodel.MaxJobSizes{})
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalDeadlineOverCap, refusal.Rule)

	refusal, refused = rules.Rules{AllowedImages: []string{"ghcr.io/acme"}, MaxDeadlineSeconds: 60}.Check(task("ghcr.io/acme/sales@"+digest, 60), pkgmodel.MaxJobSizes{})
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalUnknownSecretRole, refusal.Rule, "no setting maps a role")
}

// Every recipe execution-controller writes passes the rules the chart sets
// by default for its images: continuo's own repositories and the team image
// prefix, and the longest deadline continuo writes.
func TestEveryGoldenRecipePassesTheChartsDefaultRules(t *testing.T) {
	paths, err := filepath.Glob(goldenDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, p := range paths {
		name := strings.TrimSuffix(filepath.Base(p), ".recipe.json")
		refusal, refused := workerRules.Check(golden(t, name), pkgmodel.MaxJobSizes{})
		assert.False(t, refused, "%s: %s", name, refusal.Sentence())
	}
}

// A registry host names the same registry in any case, as a host name does:
// an allowed entry written in capitals allows the images of its registry, and
// an image whose host is written in capitals lies on the registry it names.
func TestARegistryHostMatchesInAnyCase(t *testing.T) {
	upper := rules.Rules{AllowedImages: []string{"GHCR.IO/acme", "Registry.Acme.com:5000"}, MaxDeadlineSeconds: 3600, SecretRoles: limited.SecretRoles}
	for _, image := range []string{"ghcr.io/acme/sales@" + digest, "GHCR.io/acme/sales@" + digest, "registry.acme.com:5000/sales@" + digest} {
		refusal, refused := checkBeforeMask(upper, task(image, 3600))
		assert.False(t, refused, "%s: %s", image, refusal.Text)
	}
	_, refused := checkBeforeMask(upper, task("ghcr.io/ACME/sales@"+digest, 3600))
	assert.True(t, refused, "a repository path is no host: it keeps its case, and capitals are no repository")
	local := rules.Rules{AllowedImages: []string{"localhost"}, MaxDeadlineSeconds: 3600, SecretRoles: limited.SecretRoles}
	refusal, refused := checkBeforeMask(local, task("LOCALHOST/acme/sales@"+digest, 3600))
	assert.False(t, refused, "LOCALHOST is the host localhost: %s", refusal.Text)
}
