package remediation_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
)

// svcScope is the edit scope of a repository whose one dbt project is at
// services/svc.
var svcScope = remediation.NewEditScope([]string{"services/svc"})

func TestEditScope_NamesEveryKindOfFileAFixMayNotChange(t *testing.T) {
	const (
		ci         = "a CI file"
		image      = "a file that builds the project's image"
		dependency = "a dependency list"
		connection = "a connection profile"
		reserved   = "a file continuo reserves for its release check"
	)
	cases := map[string]string{
		".github/dependabot.yml":           ci,
		"services/svc/.github/release.yml": ci,
		".github/actions/setup/action.yml": ci,
		".github/CODEOWNERS":               ci,
		".gitlab/ci/build.yml":             ci,
		".circleci/config.yml":             ci,
		".buildkite/pipeline.yml":          ci,
		".gitlab-ci.yml":                   ci,
		".gitlab-ci.yaml":                  ci,
		"ci/templates/dbt.gitlab-ci.yaml":  ci,
		".gitea/actions/build.yml":         ci,
		".forgejo/build.yml":               ci,
		"ci/templates/dbt.gitlab-ci.yml":   ci,
		"Jenkinsfile":                      ci,
		"azure-pipelines.yml":              ci,
		"azure-pipelines.yaml":             ci,
		"bitbucket-pipelines.yml":          ci,
		".travis.yml":                      ci,
		".drone.yml":                       ci,
		"cloudbuild.yaml":                  ci,
		"cloudbuild.yml":                   ci,
		"cloudbuild.json":                  ci,
		".pre-commit-config.yaml":          ci,
		"tools/setup/action.yml":           ci,
		"action.yaml":                      ci,
		"buildspec.yml":                    ci,
		"Jenkinsfile.deploy":               ci,
		"jenkins/Jenkinsfile-release":      ci,
		"Jenkinsfile_nightly":              ci,
		".woodpecker.yml":                  ci,
		".woodpecker.yaml":                 ci,
		".woodpecker/build.yml":            ci,
		"CODEOWNERS":                       ci,
		"docs/CODEOWNERS":                  ci,
		".azure-pipelines/build.yml":       ci,
		".tekton/pull-request.yaml":        ci,
		".semaphore/semaphore.yml":         ci,
		"appveyor.yml":                     ci,
		".appveyor.yml":                    ci,
		".cirrus.yml":                      ci,
		".cirrus.star":                     ci,
		".teamcity/settings.kts":           ci,

		"Dockerfile":                      image,
		"docker-compose.override.yml":     image,
		"docker-compose.prod.yaml":        image,
		"docker-compose-ci.yml":           image,
		"compose.override.yaml":           image,
		".devcontainer/devcontainer.json": image,
		".devcontainer.json":              image,
		".containerignore":                image,
		".gitpod.yml":                     image,
		"services/svc/Dockerfile":         image,
		"Dockerfile.prod":                 image,
		"Dockerfile-prod":                 image,
		"Dockerfile_dev":                  image,
		"Containerfile-dev":               image,
		"Containerfile_dev":               image,
		"docker/dbt.Dockerfile":           image,
		"Containerfile":                   image,
		"docker-compose.yml":              image,
		"docker-compose.yaml":             image,
		"compose.yml":                     image,
		"services/svc/compose.yaml":       image,
		"Containerfile.dev":               image,
		".dockerignore":                   image,
		"services/svc/.dockerignore":      image,
		"docker-bake.hcl":                 image,

		"requirements.txt":                   dependency,
		"services/svc/requirements-dev.txt":  dependency,
		"requirements.in":                    dependency,
		"constraints.txt":                    dependency,
		"requirements/base.txt":              dependency,
		"requirements/prod.in":               dependency,
		"requirements/prod.lock":             dependency,
		"pyproject.toml":                     dependency,
		".gitmodules":                        dependency,
		"services/svc/.python-version":       dependency,
		".tool-versions":                     dependency,
		"mise.toml":                          dependency,
		".mise.toml":                         dependency,
		"runtime.txt":                        dependency,
		"setup.py":                           dependency,
		"setup.cfg":                          dependency,
		"Pipfile":                            dependency,
		"Pipfile.lock":                       dependency,
		"poetry.lock":                        dependency,
		"uv.lock":                            dependency,
		"uv.toml":                            dependency,
		"pdm.lock":                           dependency,
		"pylock.toml":                        dependency,
		"services/svc/pylock.dev.toml":       dependency,
		"pip.conf":                           dependency,
		"pip.ini":                            dependency,
		"environment.yml":                    dependency,
		"environment.yaml":                   dependency,
		"services/svc/packages.yml":          dependency,
		"services/svc/dependencies.yml":      dependency,
		"services/svc/package-lock.yml":      dependency,
		"requirements.lock":                  dependency,
		"requirements-dev.lock":              dependency,
		"poetry.toml":                        dependency,
		"pdm.toml":                           dependency,
		".pdm.toml":                          dependency,
		"pixi.toml":                          dependency,
		"pixi.lock":                          dependency,
		"conda-lock.yml":                     dependency,
		"dev-requirements.txt":               dependency,
		"services/svc/test_requirements.txt": dependency,
		"dev-requirements.in":                dependency,
		"docs_requirements.in":               dependency,
		"hatch.toml":                         dependency,
		"tox.ini":                            dependency,
		"noxfile.py":                         dependency,
		".condarc":                           dependency,
		".npmrc":                             dependency,

		"services/svc/profiles.yml": connection,
		".env":                      connection,
		"services/svc/.env.prod":    connection,
		".envrc":                    connection,
		"services/svc/prod.env":     connection,
		".netrc":                    connection,
		".pypirc":                   connection,
		".pgpass":                   connection,
		".databrickscfg":            connection,
		".git-credentials":          connection,

		"services/svc/.continuo/delete-paths": reserved,
		".continuo/delete-paths":              reserved,
		"services/svc/.continuo":              reserved,
		".github":                             ci,
	}
	for p, want := range cases {
		kind, outside := svcScope.Outside(p)
		assert.True(t, outside, "%s is outside the edit scope", p)
		assert.Equal(t, want, kind, p)
	}
}

func TestEditScope_ComparesTheCleanedPathInAnyCase(t *testing.T) {
	for _, p := range []string{
		"./requirements.txt",
		"models/../requirements.txt",
		"/requirements.txt",
		"REQUIREMENTS.TXT",
		"services/svc/PROFILES.YML",
		"dockerfile",
		".GitHub/dependabot.yml",
		`.github\actions\setup\action.yml`,
		`services\svc\requirements.txt`,
		"services//svc/requirements.txt",
	} {
		_, outside := svcScope.Outside(p)
		assert.True(t, outside, "%s is outside the edit scope", p)
	}
}

func TestEditScope_KeepsTheProjectsOwnFilesInside(t *testing.T) {
	for _, p := range []string{
		"services/svc/dbt_project.yml",
		"services/svc/dbt_project.yaml",
		"services/svc/models/orders.sql",
		"services/svc/models/schema.yml",
		"services/svc/models/requirements_check.sql",
		"services/svc/seeds/requirements.csv",
		"services/svc/macros/profiles.sql",
		"services/svc/models/dockerfile_audit.sql",
		"services/svc/models/dockerfile.sql",
		"services/svc/models/containerfile.py",
		"services/svc/seeds/jenkinsfile.csv",
		"services/svc/selectors.yml",
		"services/svc/contracts/loader.odcs.yaml",
		"services/svc/scripts/loader.py",
		"services/svc/models/github/events.sql",
		"services/svc/models/environment_dim.sql",
		"services/svc/docs/requirements.md",
		"services/svc/models/jenkinsfile_runs.sql",
		"services/svc/models/marts/profiles.yml",
		"services/svc/models/packages.yml",
		"services/svc/models/dependencies.yml",
		"services/svc/seeds/dependencies.yml",
		"services/svc/snapshots/package-lock.yml",
		"services/svc/macros/profiles.yml",
		"services/svc/analyses/packages.yml",
		"services/svc/models/marts/action.yml",
	} {
		kind, outside := svcScope.Outside(p)
		assert.False(t, outside, "%s stays inside the edit scope (read as %q)", p, kind)
	}
}

// A conda environment is read wherever an image's Dockerfile points, so it
// stays outside the scope in dbt's resource folders too: an ML project keeps
// one beside each model, under models/. tests/ is a Python project's folder as
// much as dbt's, so dbt's names stay outside the scope there.
func TestEditScope_KeepsCondaEnvironmentsAndTestFoldersOutside(t *testing.T) {
	for p, want := range map[string]string{
		"services/ml/models/xgb/environment.yml":      "a dependency list",
		"services/svc/models/environment.yaml":        "a dependency list",
		"services/svc/tests/profiles.yml":             "a connection profile",
		"services/svc/tests/integration/packages.yml": "a dependency list",
	} {
		kind, outside := svcScope.Outside(p)
		assert.True(t, outside, "%s is outside the edit scope", p)
		assert.Equal(t, want, kind, p)
	}
}

func TestEditScope_WithinLeavesOutEveryEditOfAFileOutsideIt(t *testing.T) {
	d := remediation.Draft{Rationale: "kept", Edits: []remediation.Edit{
		{Path: "services/svc/models/orders.sql"},
		{Path: "services/svc/requirements.txt"},
		{Path: "services/svc/models/orders_v2.sql", RenamedFrom: "services/svc/profiles.yml"},
		{Path: "services/svc/models/orders_v3.sql", RenamedFrom: "services/svc/models/orders_v2.sql"},
		{Path: "services/svc/dbt_project.yml"},
	}}

	got := svcScope.Within(d)

	assert.Equal(t, []remediation.Edit{
		{Path: "services/svc/models/orders.sql"},
		{Path: "services/svc/models/orders_v3.sql", RenamedFrom: "services/svc/models/orders_v2.sql"},
		{Path: "services/svc/dbt_project.yml"},
	}, got.Edits)
	assert.Equal(t, "kept", got.Rationale)
	assert.Len(t, d.Edits, 5, "the draft it is called on keeps its edits")
}

func TestEditScope_FindingsNamesEachFileOutsideTheScopeOnce(t *testing.T) {
	d := remediation.Draft{Edits: []remediation.Edit{
		{Path: "services/svc/models/orders.sql"},
		{Path: "services/svc/requirements.txt"},
		{Path: "services/svc/models/orders_v2.sql", RenamedFrom: "services/svc/profiles.yml"},
		{Path: "services/svc/requirements.txt"},
		{Path: "./services/svc/requirements.txt"},
		{Path: "services/svc/Requirements.txt"},
		{Path: "services/svc/dbt_project.yml"},
	}}

	assert.Equal(t, []remediation.Finding{
		{Code: "edit_out_of_scope", Message: "services/svc/requirements.txt is a dependency list, which a fix may not change; a fix that needs it is left to a person"},
		{Code: "edit_out_of_scope", Message: "services/svc/profiles.yml is a connection profile, which a fix may not change; a fix that needs it is left to a person"},
		{Code: "edit_out_of_scope", Message: "services/svc/Requirements.txt is a dependency list, which a fix may not change; a fix that needs it is left to a person"},
	}, svcScope.Findings(d), "a path that differs only in case is another file")
}

func TestEditScope_FindingsIsEmptyForADraftInsideTheScope(t *testing.T) {
	d := remediation.Draft{Edits: []remediation.Edit{
		{Path: "services/svc/models/orders_v2.sql", RenamedFrom: "services/svc/models/orders.sql"},
		{Path: "services/svc/dbt_project.yml"},
	}}

	assert.Empty(t, svcScope.Findings(d))
}

// dbt's own names are properties files only under a resource folder right
// below a project's root: a folder that only shares a resource folder's name,
// such as a monorepo's models/ that holds the projects themselves, is no
// resource folder, and the profile at that project's root stays outside.
func TestEditScope_DBTNamesAreInsideOnlyUnderAProjectsResourceFolder(t *testing.T) {
	scope := remediation.NewEditScope([]string{"models/marketing", "./analysis/", "services/svc"})
	for p, inside := range map[string]bool{
		"models/marketing/profiles.yml":              false,
		"models/marketing/packages.yml":              false,
		"models/marketing/models/marts/profiles.yml": true,
		"analysis/dependencies.yml":                  false,
		"analysis/analyses/package-lock.yml":         true,
		"services/svc/seeds/packages.yml":            true,
		"services/svc/profiles/profiles.yml":         false,
		"services/other/models/profiles.yml":         false,
		"services/svc/models/.github/x.yml":          false,
	} {
		_, outside := scope.Outside(p)
		assert.Equal(t, !inside, outside, p)
	}
}

func TestEditScope_AProjectAtTheRepositoryRootHasItsResourceFoldersAtTheTop(t *testing.T) {
	for _, root := range []string{"", "."} {
		scope := remediation.NewEditScope([]string{root})
		_, outside := scope.Outside("models/marts/profiles.yml")
		assert.False(t, outside, "root %q", root)
		_, outside = scope.Outside("profiles.yml")
		assert.True(t, outside, "root %q", root)
	}
}

// A project whose root lies inside another project's resource folder is read
// from its own root, so the profile at that root stays outside whichever root
// the scope lists first.
func TestEditScope_ANestedProjectIsReadFromItsOwnRoot(t *testing.T) {
	for _, roots := range [][]string{{"", "models/legacy"}, {"models/legacy", ""}} {
		scope := remediation.NewEditScope(roots)
		_, outside := scope.Outside("models/legacy/profiles.yml")
		assert.True(t, outside, "roots %q", roots)
		_, outside = scope.Outside("models/legacy/models/profiles.yml")
		assert.False(t, outside, "roots %q", roots)
		_, outside = scope.Outside("models/marts/profiles.yml")
		assert.False(t, outside, "roots %q", roots)
	}
}

func TestEditScope_WithNoProjectRootDBTNamesAreOutsideInEveryFolder(t *testing.T) {
	scope := remediation.NewEditScope(nil)
	for _, p := range []string{"models/marts/profiles.yml", "services/svc/models/packages.yml"} {
		kind, outside := scope.Outside(p)
		assert.True(t, outside, p)
		assert.NotEmpty(t, kind, p)
	}
}
