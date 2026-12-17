// Package tenantfiles is where each tenant's files sit in object storage:
// every key under tenants/<tenant>/, the files of the tenant's projects under
// tenants/<tenant>/projects/, so no project name meets the tenant's other
// folders (topologies/, backups/, logs/, run-results/, seed-checks/,
// candidate-sql/). topology-controller's adapters/candidate_object_key.py and
// dbt/dbt_upload write the same keys.
package tenantfiles

import (
	"errors"
	"fmt"
	"strings"
)

// Root is the folder that holds every tenant's folder.
const Root = "tenants/"

// projects is the folder, in a tenant's folder, of its projects' files.
const projects = "projects/"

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
	return Key(tenant, projects+rest)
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
