// Package secretroles holds the worker's map of each project's secret roles to
// the Secrets it attaches for them (WORKER_SECRET_ROLES). A recipe names a
// container's roles (recipe.Role); the worker looks each one up for the
// recipe's project, refuses a recipe whose role finds nothing
// (unknown_secret_role), and attaches the Secret by name, never reading it.
package secretroles

import (
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Map maps a project's name to its roles.
type Map map[string]Project

// Project is what one project's roles map to: a Mapping for each of
// warehouse, warehouse_verify and csv_source it maps, and the
// continuo-api-<name> Secrets its api_secret roles may name.
type Project struct {
	Roles      map[model.SecretRole]Mapping
	APISecrets []string
}

// Mapping is the Secret one role maps to. With no Keys the container gets
// every key of Secret; with Keys only those, each as its environment name.
// Values are plain environment values that come with the role, such as a
// storage endpoint and region.
type Mapping struct {
	Secret string
	Keys   []Key
	Values []Value
}

// Key is one key of a Mapping's Secret and the environment name the
// container receives it as.
type Key struct {
	Env string
	Key string
}

// Value is one plain environment value of a Mapping.
type Value struct {
	Env   string
	Value string
}

// Find returns what role maps to for project, and false when it maps to
// nothing: a project the map does not name, a role the project does not map,
// or an api_secret Secret the project may not use. An api_secret role maps to
// its own Secret, whole.
func (m Map) Find(project string, role recipe.Role) (Mapping, bool) {
	p, ok := m[project]
	if !ok {
		return Mapping{}, false
	}
	if role.Name == model.SecretRoleAPISecret {
		if role.Secret == "" || !slices.Contains(p.APISecrets, role.Secret) {
			return Mapping{}, false
		}
		return Mapping{Secret: role.Secret}, true
	}
	mapping, ok := p.Roles[role.Name]
	return mapping, ok
}
