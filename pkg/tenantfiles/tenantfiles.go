// Package tenantfiles is where each tenant's files sit in object storage:
// every key under tenants/<tenant>/, the files of the tenant's projects under
// tenants/<tenant>/projects/, so no project name meets the tenant's other
// folders (topologies/, backups/, logs/, run-results/, seed-checks/,
// candidate-sql/). The files of the sealed folders (Sealed) are kept sealed
// with the tenant's key (pkg/objectstore/sealed). topology-controller's
// adapters (candidate_object_key.py, sealed_object.py) and dbt/dbt_upload
// write the same keys and seal the same folders.
package tenantfiles

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Root is the folder that holds every tenant's folder.
const Root = "tenants/"

// ProjectsFolder is the folder, in a tenant's folder, of its projects' files.
const ProjectsFolder = "projects"

// sealedFolders are the folders, in a tenant's folder, whose files are kept
// sealed: the failed-log copies, the run results, the files of the tenant's
// projects (manifests, compile extras, compiled code, parse caches, source
// overlays), the seed check files and the Python candidate specs.
var sealedFolders = []string{"logs", "run-results", ProjectsFolder, "seed-checks", "candidate-sql"}

// ErrNotATenantKey is the error of a key in no tenant's folder.
var ErrNotATenantKey = errors.New("the key is in no tenant's folder")

// Key is the key of the file at rest in tenant's folder:
// tenants/<tenant>/<rest>.
func Key(tenant, rest string) string {
	return Root + tenant + "/" + rest
}

// ProjectKey is the key of the file at rest in the folder of tenant's
// projects, rest starting with the project: tenants/<tenant>/projects/<rest>.
func ProjectKey(tenant, rest string) string {
	return Key(tenant, ProjectsFolder+"/"+rest)
}

// TenantOf is the tenant whose folder key is in: key is
// tenants/<tenant>/<rest>, neither empty.
func TenantOf(key string) (string, error) {
	rest, ok := strings.CutPrefix(key, Root)
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrNotATenantKey, key)
	}
	tenant, inside, ok := strings.Cut(rest, "/")
	if !ok || tenant == "" || inside == "" {
		return "", fmt.Errorf("%w: %q", ErrNotATenantKey, key)
	}
	return tenant, nil
}

// CheckKey refuses, with ErrNotATenantKey, a key in Root that names no
// tenant, such as tenants//logs/x.log; any other key passes.
func CheckKey(key string) error {
	if !strings.HasPrefix(key, Root) {
		return nil
	}
	_, err := TenantOf(key)
	return err
}

// Readable reports whether a request that acts for tenant may read the object
// at key: a key in tenant's own folder, or a key in no tenant's folder.
func Readable(key, tenant string) bool {
	owner, err := TenantOf(key)
	if err != nil {
		return !strings.HasPrefix(key, Root)
	}
	return tenant != "" && owner == tenant
}

// Sealed reports whether the object at key is kept sealed: a file in one of
// a tenant's sealed folders, tenants/<tenant>/<folder>/<rest>.
func Sealed(key string) bool {
	if _, err := TenantOf(key); err != nil {
		return false
	}
	_, inside, _ := strings.Cut(strings.TrimPrefix(key, Root), "/")
	folder, rest, ok := strings.Cut(inside, "/")
	return ok && rest != "" && slices.Contains(sealedFolders, folder)
}
