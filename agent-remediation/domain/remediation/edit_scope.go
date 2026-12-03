package remediation

import (
	"fmt"
	"path"
	"strings"
)

// FindingEditOutOfScope is the code of the finding the runner makes, in every
// pre-flight pass and whatever the type lists, for an edit of a file outside
// the edit scope. It is also the name the runner gives that rule's result in
// the pass.
const FindingEditOutOfScope = "edit_out_of_scope"

// The kinds of file outside the edit scope, as a finding names them.
const (
	scopeCI         = "a CI file"
	scopeImage      = "a file that builds the project's image"
	scopeDependency = "a dependency list"
	scopeConnection = "a connection profile"
	scopeReserved   = "a file continuo reserves for its release check"
)

// outOfScopeDirs are the folders, in lower case, every file of which is
// outside the edit scope at any depth: the CI settings of GitHub, GitLab,
// Gitea, Forgejo, Woodpecker, CircleCI, Buildkite, Azure Pipelines, Tekton,
// Semaphore and TeamCity, .devcontainer, whose settings build an image and run
// its commands, and .continuo, whose delete-paths member the release check's
// source overlay reserves. A file of a folder's name is outside too: a file
// .continuo would collide with the overlay's .continuo/delete-paths member.
var outOfScopeDirs = map[string]string{
	".continuo":        scopeReserved,
	".github":          scopeCI,
	".gitlab":          scopeCI,
	".gitea":           scopeCI,
	".forgejo":         scopeCI,
	".woodpecker":      scopeCI,
	".circleci":        scopeCI,
	".buildkite":       scopeCI,
	".azure-pipelines": scopeCI,
	".tekton":          scopeCI,
	".semaphore":       scopeCI,
	".teamcity":        scopeCI,
	".devcontainer":    scopeImage,
}

// outOfScopeNames are the file names, in lower case, outside the edit scope in
// any folder.
var outOfScopeNames = map[string]string{
	".gitlab-ci.yml":          scopeCI,
	".gitlab-ci.yaml":         scopeCI,
	"jenkinsfile":             scopeCI,
	"azure-pipelines.yml":     scopeCI,
	"azure-pipelines.yaml":    scopeCI,
	"bitbucket-pipelines.yml": scopeCI,
	".travis.yml":             scopeCI,
	".drone.yml":              scopeCI,
	"cloudbuild.yaml":         scopeCI,
	"cloudbuild.yml":          scopeCI,
	"cloudbuild.json":         scopeCI,
	// pre-commit runs hooks fetched from other repositories, in CI and on
	// every developer's machine.
	".pre-commit-config.yaml": scopeCI,
	"buildspec.yml":           scopeCI,
	".woodpecker.yml":         scopeCI,
	".woodpecker.yaml":        scopeCI,
	"codeowners":              scopeCI,
	"appveyor.yml":            scopeCI,
	".appveyor.yml":           scopeCI,
	".cirrus.yml":             scopeCI,
	".cirrus.star":            scopeCI,

	"dockerfile":         scopeImage,
	"containerfile":      scopeImage,
	".dockerignore":      scopeImage,
	".containerignore":   scopeImage,
	"docker-bake.hcl":    scopeImage,
	".devcontainer.json": scopeImage,
	".gitpod.yml":        scopeImage,
	// A compose file's build section builds an image.
	"docker-compose.yml":  scopeImage,
	"docker-compose.yaml": scopeImage,
	"compose.yml":         scopeImage,
	"compose.yaml":        scopeImage,

	"pyproject.toml": scopeDependency,
	// A submodule is source fetched from another repository, and
	// .python-version picks the interpreter an image installs.
	".gitmodules":     scopeDependency,
	".python-version": scopeDependency,
	".tool-versions":  scopeDependency,
	"mise.toml":       scopeDependency,
	".mise.toml":      scopeDependency,
	"runtime.txt":     scopeDependency,
	"setup.py":        scopeDependency,
	"setup.cfg":       scopeDependency,
	"pipfile":         scopeDependency,
	"pipfile.lock":    scopeDependency,
	"poetry.lock":     scopeDependency,
	"uv.lock":         scopeDependency,
	"uv.toml":         scopeDependency,
	"pdm.lock":        scopeDependency,
	"pdm.toml":        scopeDependency,
	".pdm.toml":       scopeDependency,
	"poetry.toml":     scopeDependency,
	"pixi.toml":       scopeDependency,
	"pixi.lock":       scopeDependency,
	"conda-lock.yml":  scopeDependency,
	"pylock.toml":     scopeDependency,
	"pip.conf":        scopeDependency,
	"pip.ini":         scopeDependency,
	"hatch.toml":      scopeDependency,
	// tox installs the dependencies its file lists and runs its commands, in CI
	// and on every developer's machine.
	"tox.ini": scopeDependency,
	// nox does what tox does, from a Python file.
	"noxfile.py": scopeDependency,
	".condarc":   scopeDependency,
	".npmrc":     scopeDependency,
	// A conda environment is read wherever an image's Dockerfile points, so it
	// is outside the scope in every folder, dbt's resource folders included.
	"environment.yml":  scopeDependency,
	"environment.yaml": scopeDependency,

	".env":             scopeConnection,
	".envrc":           scopeConnection,
	".netrc":           scopeConnection,
	".pypirc":          scopeConnection,
	".pgpass":          scopeConnection,
	".databrickscfg":   scopeConnection,
	".git-credentials": scopeConnection,
}

// propertiesFileNames are file names, in lower case, outside the edit scope in
// any folder but a project's resource folders (dbtResourceDirs), where a dbt
// properties file may carry them, such as profiles.yml for a model named
// profiles: dbt's own names, since dbt reads its dependency lists only beside
// dbt_project.yml and its connection profiles from its profiles folder, and a
// composite GitHub action's, which GitHub Actions runs wherever it sits.
var propertiesFileNames = map[string]string{
	"packages.yml":     scopeDependency,
	"dependencies.yml": scopeDependency,
	"package-lock.yml": scopeDependency,
	"profiles.yml":     scopeConnection,
	"action.yml":       scopeCI,
	"action.yaml":      scopeCI,
}

// dbtResourceDirs are the folders, in lower case, of dbt's default resource
// paths, right below a project's root: under one of them a file with one of
// propertiesFileNames is a dbt properties file. tests is left out: a Python
// project keeps its tests and their settings there too.
var dbtResourceDirs = map[string]bool{
	"models":    true,
	"seeds":     true,
	"snapshots": true,
	"macros":    true,
	"analyses":  true,
	"analysis":  true,
}

// outOfScopePatterns are the file name patterns, in lower case, outside the
// edit scope in any folder: a name that starts with prefix and ends with
// suffix.
var outOfScopePatterns = []struct{ prefix, suffix, kind string }{
	{"", ".gitlab-ci.yml", scopeCI},
	{"", ".gitlab-ci.yaml", scopeCI},
	{"jenkinsfile.", "", scopeCI},
	{"dockerfile.", "", scopeImage},
	{"", ".dockerfile", scopeImage},
	{"containerfile.", "", scopeImage},
	// A compose file's build section builds an image, and docker compose reads
	// docker-compose.override.yml beside docker-compose.yml on its own.
	{"docker-compose.", ".yml", scopeImage},
	{"docker-compose.", ".yaml", scopeImage},
	{"docker-compose-", ".yml", scopeImage},
	{"docker-compose-", ".yaml", scopeImage},
	{"docker-compose_", ".yml", scopeImage},
	{"docker-compose_", ".yaml", scopeImage},
	{"compose.", ".yml", scopeImage},
	{"compose.", ".yaml", scopeImage},
	{"requirements", ".txt", scopeDependency},
	{"requirements", ".in", scopeDependency},
	{"requirements", ".lock", scopeDependency},
	{"", "-requirements.txt", scopeDependency},
	{"", "_requirements.txt", scopeDependency},
	{"", "-requirements.in", scopeDependency},
	{"", "_requirements.in", scopeDependency},
	{"constraints", ".txt", scopeDependency},
	{"pylock.", ".toml", scopeDependency},
	{".env.", "", scopeConnection},
	{"", ".env", scopeConnection},
}

// projectCodeExtensions are the extensions, in lower case, of a project's own
// code and data: a name that only starts like a pattern of outOfScopePatterns
// and ends in one of them, such as dockerfile.sql or jenkinsfile.py, is a model,
// a seed or a script of the project.
var projectCodeExtensions = map[string]bool{".sql": true, ".py": true, ".csv": true}

// EditScope is the files a fix may change. A file outside it is a CI file, a
// file that builds the project's image, a dependency list, a connection
// profile or a file continuo reserves for its release check (under .continuo).
// Names are compared in any case, a backslash separates folders like a slash
// does, and a path is cleaned first, so ./requirements.txt and
// models/../requirements.txt are requirements.txt. A name is outside the scope
// in every folder, except the names a properties file may carry
// (propertiesFileNames) under a resource folder (dbtResourceDirs) right below
// one of the scope's project roots. dbt_project.yml stays inside the scope: the fix
// of a duplicate table may rename a model there.
type EditScope struct {
	// roots are the repository paths of the projects, as scopeKey writes them:
	// the empty string for a project at the repository's root.
	roots []string
}

// NewEditScope returns the edit scope of a repository whose projects sit at
// projectRoots, repository-relative paths ("" or "." for the repository's
// root). With no root, the names a properties file may carry are outside the
// scope in every folder.
func NewEditScope(projectRoots []string) EditScope {
	roots := make([]string, 0, len(projectRoots))
	for _, r := range projectRoots {
		roots = append(roots, scopeKey(r))
	}
	return EditScope{roots: roots}
}

// Outside reports whether a fix may not change the file at p, a path as an
// edit names it, and what kind of file it is.
func (s EditScope) Outside(p string) (kind string, outside bool) {
	key := scopeKey(p)
	parts := strings.Split(key, "/")
	name := parts[len(parts)-1]
	for _, dir := range parts[:len(parts)-1] {
		if kind, ok := outOfScopeDirs[dir]; ok {
			return kind, true
		}
		if dir == "requirements" && (strings.HasSuffix(name, ".txt") || strings.HasSuffix(name, ".in") || strings.HasSuffix(name, ".lock")) {
			return scopeDependency, true
		}
	}
	if kind, ok := outOfScopeDirs[name]; ok {
		return kind, true
	}
	if kind, ok := outOfScopeNames[name]; ok {
		return kind, true
	}
	if kind, ok := propertiesFileNames[name]; ok && !s.underResourceFolder(key) {
		return kind, true
	}
	for _, pat := range outOfScopePatterns {
		if pat.suffix == "" && projectCodeExtensions[path.Ext(name)] {
			// dockerfile.sql is a model named dockerfile, not a Dockerfile.
			continue
		}
		if strings.HasPrefix(name, pat.prefix) && strings.HasSuffix(name, pat.suffix) {
			return pat.kind, true
		}
	}
	if kind, ok := variantKind(name); ok {
		return kind, true
	}
	return "", false
}

// underResourceFolder reports whether key, a path as scopeKey writes it, names
// a file under one of dbt's resource folders right below the project root that
// holds it: the longest of the scope's roots key sits under, so a project whose
// root lies inside another project's resource folder keeps its own
// profiles.yml and packages.yml outside the scope.
func (s EditScope) underResourceFolder(key string) bool {
	rest, found := "", false
	for _, root := range s.roots {
		r := key
		if root != "" {
			var ok bool
			if r, ok = strings.CutPrefix(key, root+"/"); !ok {
				continue
			}
		}
		if !found || len(r) < len(rest) {
			rest, found = r, true
		}
	}
	if !found {
		return false
	}
	dir, below, ok := strings.Cut(rest, "/")
	return ok && below != "" && dbtResourceDirs[dir]
}

// variantBases are the file names, in lower case, whose variants with a suffix
// after a hyphen or an underscore are outside the edit scope too.
var variantBases = []struct{ base, kind string }{
	{"dockerfile", scopeImage},
	{"containerfile", scopeImage},
	{"jenkinsfile", scopeCI},
}

// variantKind reports whether name, in lower case, is a Dockerfile, a
// Containerfile or a Jenkinsfile with a suffix after a hyphen or an underscore
// and no extension, such as dockerfile-prod or jenkinsfile_deploy, and its
// kind. A name with an extension, such as dockerfile_audit.sql, is a file of
// the project.
func variantKind(name string) (string, bool) {
	if strings.Contains(name, ".") {
		return "", false
	}
	for _, v := range variantBases {
		if strings.HasPrefix(name, v.base+"-") || strings.HasPrefix(name, v.base+"_") {
			return v.kind, true
		}
	}
	return "", false
}

// scopeKey is p as EditScope compares it: in lower case, with
// backslashes read as slashes, cleaned, and with no leading slash.
func scopeKey(p string) string {
	p = strings.ReplaceAll(strings.ToLower(p), `\`, "/")
	return strings.TrimPrefix(path.Clean("/"+p), "/")
}

// fileKey is p as the file it names: cleaned like scopeKey but in its own
// case, so two paths that differ only in case are two files.
func fileKey(p string) string {
	return strings.TrimPrefix(path.Clean("/"+strings.ReplaceAll(p, `\`, "/")), "/")
}

// Within returns d with only the edits inside the scope: an edit that changes,
// writes or moves away a file outside it is left out.
func (s EditScope) Within(d Draft) Draft {
	edits := make([]Edit, 0, len(d.Edits))
	for _, e := range d.Edits {
		if s.Holds(e) {
			edits = append(edits, e)
		}
	}
	d.Edits = edits
	return d
}

// Holds reports whether e changes only a file inside the scope: neither the
// file it writes nor the file it moves away is outside it.
func (s EditScope) Holds(e Edit) bool {
	if _, outside := s.Outside(e.Path); outside {
		return false
	}
	if _, outside := s.Outside(e.RenamedFrom); e.RenamedFrom != "" && outside {
		return false
	}
	return true
}

// Findings returns the finding edit_out_of_scope for each file outside the
// scope that d's edits change, write or move away, once per file, in edit
// order.
func (s EditScope) Findings(d Draft) []Finding {
	var out []Finding
	seen := map[string]bool{}
	for _, e := range d.Edits {
		for _, p := range []string{e.RenamedFrom, e.Path} {
			if p == "" || seen[fileKey(p)] {
				continue
			}
			kind, outside := s.Outside(p)
			if !outside {
				continue
			}
			seen[fileKey(p)] = true
			out = append(out, Finding{Code: FindingEditOutOfScope, Message: fmt.Sprintf(editOutOfScopeMessage, p, kind)})
		}
	}
	return out
}

// editOutOfScopeMessage is the message of the finding edit_out_of_scope, naming
// the file and its kind. The model reads it in its revision, and the person a
// node is handed over to reads it as the reason.
const editOutOfScopeMessage = "%s is %s, which a fix may not change; a fix that needs it is left to a person"
