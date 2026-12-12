package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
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
		switch model.SecretRole(role) {
		case model.SecretRoleAPISecret:
			mapping = `["continuo-api-x"]`
		case model.SecretRoleCSVSource:
			mapping = `{"secret": "s", "keys": {"AWS_ACCESS_KEY_ID": "id"}}`
		}
		_, err := parseSecretRoles([]byte(`{"sales": {"` + role + `": ` + mapping + `}}`))
		assert.NoError(t, err, role)
	}
}

// chartRule is what values.schema.json requires of one string of a
// worker.secretRoles mapping: its pattern and its length bounds.
type chartRule struct {
	Pattern   string `json:"pattern"`
	MinLength *int   `json:"minLength"`
	MaxLength *int   `json:"maxLength"`
}

// accepts reports whether the chart's schema accepts s under r.
func (r chartRule) accepts(t *testing.T, s string) bool {
	t.Helper()
	require.NotEmpty(t, r.Pattern, "the chart's schema gives this string no pattern")
	if r.MinLength != nil && len(s) < *r.MinLength || r.MaxLength != nil && len(s) > *r.MaxLength {
		return false
	}
	return regexp.MustCompile(r.Pattern).MatchString(s)
}

// chartSecretRoleRules reads, from the chart's values.schema.json, the rules
// of a mapping's Secret, of an environment name under keys and under values,
// of a Secret key and of an api_secret Secret.
func chartSecretRoleRules(t *testing.T) (secret, keyEnv, valueEnv, key, apiSecret chartRule) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Definitions struct {
			SecretRoleMapping struct {
				Properties struct {
					Secret chartRule `json:"secret"`
					Keys   struct {
						PropertyNames        chartRule `json:"propertyNames"`
						AdditionalProperties chartRule `json:"additionalProperties"`
					} `json:"keys"`
					Values struct {
						PropertyNames chartRule `json:"propertyNames"`
					} `json:"values"`
				} `json:"properties"`
			} `json:"secretRoleMapping"`
		} `json:"definitions"`
		Properties struct {
			Worker struct {
				Properties struct {
					SecretRoles struct {
						AdditionalProperties struct {
							Properties struct {
								APISecret struct {
									Items chartRule `json:"items"`
								} `json:"api_secret"`
							} `json:"properties"`
						} `json:"additionalProperties"`
					} `json:"secretRoles"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	m := schema.Definitions.SecretRoleMapping.Properties
	return m.Secret, m.Keys.PropertyNames, m.Values.PropertyNames, m.Keys.AdditionalProperties,
		schema.Properties.Worker.Properties.SecretRoles.AdditionalProperties.Properties.APISecret.Items
}

// The chart's schema and the worker's settings agree on every string of a
// worker.secretRoles mapping, branch by branch: a value the chart accepted
// and the worker refused would render and then stop the worker at startup.
// The examples are each form one side's check refuses (IsDNS1123Subdomain,
// IsCIdentifier, IsConfigMapKey, model.ValidateApiSecretRef), both ends of
// each length and one past them.
func TestTheChartAndTheWorkerAgreeOnEverySecretRoleString(t *testing.T) {
	secret, keyEnv, valueEnv, key, apiSecret := chartSecretRoleRules(t)
	long := func(prefix string, n int) string { return prefix + strings.Repeat("a", n-len(prefix)) }
	worker := func(roles string) bool {
		_, err := parseSecretRoles([]byte(roles))
		return err == nil
	}
	quote := func(s string) string {
		b, err := json.Marshal(s)
		require.NoError(t, err)
		return string(b)
	}
	for _, s := range []string{"s", "a.b", "a-b", "a1", "", "-a", "a-", "A", "a_b", ".a", "a.", "a..b", "a b",
		long("", 253), long("", 254)} {
		assert.Equal(t, secret.accepts(t, s), worker(`{"sales": {"warehouse": {"secret": `+quote(s)+`}}}`), "secret %q", s)
	}
	for _, s := range []string{"A", "_a", "a1", "A_B", "", "1a", "A-B", "A B", "A.B"} {
		assert.Equal(t, keyEnv.accepts(t, s), worker(`{"sales": {"warehouse": {"secret": "s", "keys": {`+quote(s)+`: "k"}}}}`), "environment name %q", s)
		assert.Equal(t, valueEnv.accepts(t, s), worker(`{"sales": {"warehouse": {"secret": "s", "values": {`+quote(s)+`: "v"}}}}`), "value's environment name %q", s)
	}
	for _, s := range []string{"k", "a-1_.B", ".x", "a..b", "", ".", "..", "..x", "a b", "a/b", long("", 253), long("", 254)} {
		assert.Equal(t, key.accepts(t, s), worker(`{"sales": {"warehouse": {"secret": "s", "keys": {"K": `+quote(s)+`}}}}`), "key %q", s)
	}
	for _, s := range []string{"continuo-api-x", "continuo-api-a-1", "continuo-api-", "continuo-api-X", "continuo-api-a.b",
		"continuo-api--a", "continuo-api-a-", "other", long("continuo-api-", 253), long("continuo-api-", 254)} {
		assert.Equal(t, apiSecret.accepts(t, s), worker(`{"sales": {"api_secret": [`+quote(s)+`]}}`), "api_secret %q", s)
	}
}

// Two projects that each break a rule are refused naming the first by name,
// whatever order the JSON lists them in, so one setting always gives one
// error.
func TestSecretRolesNameTheFirstBrokenProjectByName(t *testing.T) {
	for _, raw := range []string{
		`{"b": {"admin": {"secret": "s"}}, "a": {"warehouse": {}}}`,
		`{"a": {"warehouse": {}}, "b": {"admin": {"secret": "s"}}}`,
	} {
		for range 20 {
			_, err := parseSecretRoles([]byte(raw))
			require.Error(t, err)
			assert.True(t, strings.HasPrefix(err.Error(), "project a: warehouse:"), err.Error())
		}
	}
}

// The chart's schema and the worker agree on when a csv_source mapping names
// its keys: with none, with an empty keys object, and with one key.
func TestTheChartAndTheWorkerAgreeOnCSVSourceKeys(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					SecretRoles struct {
						AdditionalProperties struct {
							Properties struct {
								CSVSource struct {
									AllOf []struct {
										Required   []string `json:"required"`
										Properties struct {
											Keys struct {
												MinProperties int `json:"minProperties"`
											} `json:"keys"`
										} `json:"properties"`
									} `json:"allOf"`
								} `json:"csv_source"`
							} `json:"properties"`
						} `json:"additionalProperties"`
					} `json:"secretRoles"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	required, minKeys := false, 0
	for _, part := range schema.Properties.Worker.Properties.SecretRoles.AdditionalProperties.Properties.CSVSource.AllOf {
		required = required || slices.Contains(part.Required, "keys")
		minKeys = max(minKeys, part.Properties.Keys.MinProperties)
	}
	chart := func(keys map[string]string) bool { return (keys != nil || !required) && len(keys) >= minKeys }
	for _, keys := range []map[string]string{nil, {}, {"AWS_ACCESS_KEY_ID": "id"}} {
		mapping := map[string]any{"secret": "s3-keys"}
		if keys != nil {
			mapping["keys"] = keys
		}
		raw, err := json.Marshal(map[string]any{"sales": map[string]any{"csv_source": mapping}})
		require.NoError(t, err)
		_, werr := parseSecretRoles(raw)
		assert.Equal(t, chart(keys), werr == nil, "csv_source keys %v", keys)
	}
}
