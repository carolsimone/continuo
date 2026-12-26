package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation"
)

// roleMappingJSON is one role's mapping in WORKER_SECRET_ROLES: the Secret,
// the keys of it the container receives (environment name to key; none for
// every key) and plain values (environment name to value).
type roleMappingJSON struct {
	Secret string            `json:"secret"`
	Keys   map[string]string `json:"keys"`
	Values map[string]string `json:"values"`
}

// secretRoles reads WORKER_SECRET_ROLES, a JSON object from each project's
// name to its roles: warehouse, warehouse_verify and csv_source each map to
// {"secret", "keys", "values"}, and api_secret lists the continuo-api-<name>
// Secrets the project's nodes may name. The chart writes it from
// worker.secretRoles. Unset, empty or {} maps no role. A value the worker
// cannot apply stops it at startup: no JSON object, a project with no name, a
// role that is no secret role, a mapping with an unknown field, no Secret or
// one that is no Secret name, an environment name that is no C identifier, a
// key that is no Secret key, one environment name twice in a mapping, a
// csv_source that names no keys, or an api_secret that is no list of
// continuo-api-<name> Secrets. Projects and roles are read in name order, so
// the error names the same one whatever the order of the JSON.
func secretRoles(v *pkgconfig.Validator) secretroles.Map {
	raw := strings.TrimSpace(os.Getenv("WORKER_SECRET_ROLES"))
	if raw == "" {
		return secretroles.Map{}
	}
	out, err := parseSecretRoles([]byte(raw))
	if err != nil {
		v.Add(fmt.Sprintf("WORKER_SECRET_ROLES (%v)", err))
		return secretroles.Map{}
	}
	return out
}

func parseSecretRoles(raw []byte) (secretroles.Map, error) {
	var projects map[string]map[string]json.RawMessage
	if err := json.Unmarshal(raw, &projects); err != nil {
		return nil, fmt.Errorf("not a JSON object of projects to their roles: %w", err)
	}
	out := secretroles.Map{}
	for _, project := range slices.Sorted(maps.Keys(projects)) {
		if project == "" {
			return nil, errors.New("a project has no name")
		}
		roles := projects[project]
		p := secretroles.Project{Roles: map[model.SecretRole]secretroles.Mapping{}}
		for _, name := range slices.Sorted(maps.Keys(roles)) {
			role := model.SecretRole(name)
			switch {
			case role == model.SecretRoleAPISecret:
				apiSecrets, err := parseAPISecrets(roles[name])
				if err != nil {
					return nil, fmt.Errorf("project %s: api_secret: %w", project, err)
				}
				p.APISecrets = apiSecrets
			case role.IsValid():
				mapping, err := parseRoleMapping(roles[name])
				if err != nil {
					return nil, fmt.Errorf("project %s: %s: %w", project, role, err)
				}
				if role == model.SecretRoleCSVSource && len(mapping.Keys) == 0 {
					return nil, fmt.Errorf("project %s: csv_source names no keys: a python-csv node gets only the keys of its Secret the role names, never the whole Secret", project)
				}
				p.Roles[role] = mapping
			default:
				return nil, fmt.Errorf("project %s: %q is no secret role (%s)", project, name, secretRoleNames())
			}
		}
		out[project] = p
	}
	return out, nil
}

// secretRoleNames lists the secret roles of the vocabulary, for an error.
func secretRoleNames() string {
	names := make([]string, 0, len(model.SecretRoles()))
	for _, role := range model.SecretRoles() {
		names = append(names, string(role))
	}
	return strings.Join(names, ", ")
}

func parseAPISecrets(raw json.RawMessage) ([]string, error) {
	var secrets []string
	if err := json.Unmarshal(raw, &secrets); err != nil {
		return nil, fmt.Errorf("not a list of Secret names: %w", err)
	}
	for _, s := range secrets {
		if err := model.ValidateApiSecretRef(s); err != nil {
			return nil, err
		}
	}
	return secrets, nil
}

func parseRoleMapping(raw json.RawMessage) (secretroles.Mapping, error) {
	var m roleMappingJSON
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return secretroles.Mapping{}, fmt.Errorf("not a mapping of secret, keys and values: %w", err)
	}
	if problems := validation.IsDNS1123Subdomain(m.Secret); m.Secret == "" || len(problems) > 0 {
		return secretroles.Mapping{}, fmt.Errorf("the Secret %q is no Secret name", m.Secret)
	}
	out := secretroles.Mapping{Secret: m.Secret}
	for _, env := range slices.Sorted(maps.Keys(m.Keys)) {
		if err := checkEnvName(env); err != nil {
			return secretroles.Mapping{}, err
		}
		if key := m.Keys[env]; key == "" || len(validation.IsConfigMapKey(key)) > 0 {
			return secretroles.Mapping{}, fmt.Errorf("the key %q of %s is no Secret key", key, env)
		}
		out.Keys = append(out.Keys, secretroles.Key{Env: env, Key: m.Keys[env]})
	}
	for _, env := range slices.Sorted(maps.Keys(m.Values)) {
		if err := checkEnvName(env); err != nil {
			return secretroles.Mapping{}, err
		}
		if _, twice := m.Keys[env]; twice {
			return secretroles.Mapping{}, fmt.Errorf("%s is both a key and a value", env)
		}
		out.Values = append(out.Values, secretroles.Value{Env: env, Value: m.Values[env]})
	}
	return out, nil
}

// checkEnvName refuses an environment name that is no C identifier.
func checkEnvName(env string) error {
	if len(content.IsCIdentifier(env)) > 0 {
		return fmt.Errorf("the environment name %q is no C identifier", env)
	}
	return nil
}
