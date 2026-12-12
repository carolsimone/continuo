package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The chart's worker.secretRoles accepts exactly the roles of the
// secret_role vocabulary, the ones the worker maps: a role the chart allowed
// and the worker did not know would render and then stop the worker at
// startup, and a role the worker knows that the chart refused could never be
// mapped.
func TestTheChartsSecretRolesAreTheVocabularysRoles(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					SecretRoles struct {
						AdditionalProperties struct {
							Properties map[string]json.RawMessage `json:"properties"`
						} `json:"additionalProperties"`
					} `json:"secretRoles"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	var chart []string
	for role := range schema.Properties.Worker.Properties.SecretRoles.AdditionalProperties.Properties {
		chart = append(chart, role)
	}
	var vocabulary []string
	for _, role := range model.SecretRoles() {
		vocabulary = append(vocabulary, string(role))
	}
	slices.Sort(chart)
	slices.Sort(vocabulary)
	assert.Equal(t, vocabulary, chart)

	// Each role the chart maps parses in the worker's settings.
	for _, role := range vocabulary {
		mapping := `{"secret": "s"}`
		if role == string(model.SecretRoleAPISecret) {
			mapping = `["continuo-api-x"]`
		}
		_, err := parseSecretRoles([]byte(`{"sales": {"` + role + `": ` + mapping + `}}`))
		assert.NoError(t, err, role)
	}
}
