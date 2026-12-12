package secretroles_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
)

func settings() secretroles.Map {
	return secretroles.Map{
		"sales": {
			Roles: map[model.SecretRole]secretroles.Mapping{
				model.SecretRoleWarehouse: {Secret: "warehouse-sales"},
				model.SecretRoleCSVSource: {Secret: "job-s3",
					Keys:   []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"}},
					Values: []secretroles.Value{{Env: "AWS_DEFAULT_REGION", Value: "eu-central-1"}}},
			},
			APISecrets: []string{"continuo-api-fx"},
		},
	}
}

func TestAProjectsRoleFindsTheSecretItIsMappedTo(t *testing.T) {
	m, ok := settings().Find("sales", recipe.Role{Name: model.SecretRoleWarehouse})
	assert.True(t, ok)
	assert.Equal(t, secretroles.Mapping{Secret: "warehouse-sales"}, m)

	m, ok = settings().Find("sales", recipe.Role{Name: model.SecretRoleCSVSource})
	assert.True(t, ok)
	assert.Equal(t, "job-s3", m.Secret)
	assert.Equal(t, []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"}}, m.Keys)
	assert.Equal(t, []secretroles.Value{{Env: "AWS_DEFAULT_REGION", Value: "eu-central-1"}}, m.Values)
}

func TestARoleNoMappingNamesFindsNothing(t *testing.T) {
	_, ok := settings().Find("sales", recipe.Role{Name: model.SecretRoleWarehouseVerify})
	assert.False(t, ok, "a role the project does not map")
	_, ok = settings().Find("finance", recipe.Role{Name: model.SecretRoleWarehouse})
	assert.False(t, ok, "a project the settings do not name")
	_, ok = secretroles.Map(nil).Find("sales", recipe.Role{Name: model.SecretRoleWarehouse})
	assert.False(t, ok, "no settings")
}

// An api_secret role names its Secret, which the worker attaches whole when
// the project's mapping lists it.
func TestAnAPISecretRoleFindsItsOwnSecretWhenItsProjectMayUseIt(t *testing.T) {
	m, ok := settings().Find("sales", recipe.Role{Name: model.SecretRoleAPISecret, Secret: "continuo-api-fx"})
	assert.True(t, ok)
	assert.Equal(t, secretroles.Mapping{Secret: "continuo-api-fx"}, m)

	_, ok = settings().Find("sales", recipe.Role{Name: model.SecretRoleAPISecret, Secret: "continuo-api-github"})
	assert.False(t, ok, "an API Secret the project may not use")
}
