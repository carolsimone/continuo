package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/worker/adapters/otlpexport"
)

// loadExport reads the two settings of node telemetry export, and what is wrong with
// them.
func loadExport(t *testing.T, endpoint, headersDir string) (NodeTelemetryExport, []string) {
	t.Helper()
	t.Setenv("WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT", endpoint)
	t.Setenv("WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR", headersDir)
	v := &pkgconfig.Validator{}
	return nodeTelemetryExport(v), v.Missing()
}

func TestNodeTelemetryExportIsOffUntilItHasAnAddress(t *testing.T) {
	export, wrong := loadExport(t, "", "")
	assert.Empty(t, wrong)
	assert.Equal(t, NodeTelemetryExport{}, export)

	export, wrong = loadExport(t, "https://otlp.acme.example/otlp", "/etc/headers")
	assert.Empty(t, wrong)
	assert.Equal(t, NodeTelemetryExport{Endpoint: "https://otlp.acme.example/otlp", HeadersDir: "/etc/headers"}, export)

	_, wrong = loadExport(t, "", "/etc/headers")
	require.Len(t, wrong, 1)
	assert.Contains(t, wrong[0], "WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR")
}

// The worker accepts an address exactly when the chart does: one the chart allowed but
// the worker refused would render and then stop the worker at startup. And the sender
// can use every address the worker accepts.
func TestTheWorkerAndTheChartAcceptTheSameExportAddresses(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json")) //nolint:gosec // G304: a fixed file of the repository's chart
	require.NoError(t, err)
	type endpoint struct {
		Pattern string `json:"pattern"`
		Not     struct {
			Pattern string `json:"pattern"`
		} `json:"not"`
	}
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					Export struct {
						Properties struct {
							Endpoint endpoint `json:"endpoint"`
						} `json:"properties"`
					} `json:"nodeTelemetryExport"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	chart := schema.Properties.Worker.Properties.Export.Properties.Endpoint
	require.NotEmpty(t, chart.Pattern)
	require.NotEmpty(t, chart.Not.Pattern)

	for address, valid := range map[string]bool{
		"":                                true,
		"http://collector:4318":           true,
		"http://collector:4318/":          true,
		"http://otel.monitoring.svc:4318": true,
		"https://otlp.eu.acme.example":    true,
		"https://otlp.acme.example/otlp":  true,
		"https://api.acme.example/a/b_c~d.e/x-y/k=v,w:z@q+r": true,
		"http://10.96.0.12:65535":                            true,
		"http://collector:1":                                 true,
		"collector:4318":                                     false,
		"grpc://collector:4317":                              false,
		"HTTP://collector:4318":                              false,
		"http://":                                            false,
		"http://:4318":                                       false,
		"http://collector:":                                  false,
		"http://collector:0":                                 false,
		"http://collector:65536":                             false,
		"http://collector:04318":                             false,
		"http://-collector":                                  false,
		"http://my_collector":                                false,
		"http://[fd00::1]:4318":                              false,
		"http://user:s3cret@collector:4318":                  false,
		"http://s3cret@collector:4318":                       false,
		"https://otlp.acme.example?key=s3cret":               false,
		"https://otlp.acme.example/#s3cret":                  false,
		"https://otlp.acme.example/%2e":                      false,
		"https://otlp.acme.example/a b":                      false,
		" http://collector:4318":                             false,
		"http://collector:4318\n":                            false,
		"http://collector:4318/v1/traces":                    false,
		"http://collector:4318/v1/traces/":                   false,
		"https://otlp.acme.example/otlp/v1/traces":           false,
	} {
		_, wrong := loadExport(t, address, "")
		assert.Equal(t, valid, len(wrong) == 0, "the worker on %q: %v", address, wrong)
		for _, w := range wrong {
			assert.NotContains(t, w, "s3cret")
		}
		inChart := address == "" || regexp.MustCompile(chart.Pattern).MatchString(address) && !regexp.MustCompile(chart.Not.Pattern).MatchString(address)
		assert.Equal(t, valid, inChart, "the chart on %q", address)
		if valid && address != "" {
			_, err := otlpexport.New(address, "")
			assert.NoError(t, err)
		}
	}
}
