package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setRequired(t *testing.T) {
	t.Setenv("EXECUTION_CONTROLLER_ADDR", "execution-controller:50057")
	t.Setenv("K8S_NAMESPACE", "continuo")
	t.Setenv("WORKER_IDENTITY_SECRET", "worker-identity")
	t.Setenv("WORKER_REGISTRATION_SECRET", "worker-registration")
	t.Setenv("JOB_SERVICE_ACCOUNT", "continuo-job")
	t.Setenv("JOB_TTL_SECONDS", "")
	t.Setenv("EXECUTION_CONTROLLER_SERVER_NAME", "")
	t.Setenv("WORKER_ID", "")
	t.Setenv("WORKER_JOB_CAPACITY", "")
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy"} {
		t.Setenv(key, "")
	}
}

func TestLoad_Defaults(t *testing.T) {
	setRequired(t)
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, "execution-controller", cfg.ExecutionControllerServerName, "the server name defaults to the address's host")
	assert.Equal(t, "worker", cfg.WorkerID)
	assert.Equal(t, uint32(50), cfg.JobCapacity)
	assert.Equal(t, "8097", cfg.HTTPPort)
	assert.Equal(t, "continuo-job", cfg.JobServiceAccount)
	assert.Equal(t, 30*time.Minute, cfg.JobTTL, "a finished Job is kept 30 minutes once its exit record is stored")
}

func TestLoad_ReadsTheJobTTL(t *testing.T) {
	setRequired(t)
	t.Setenv("JOB_TTL_SECONDS", "600")
	v := &pkgconfig.Validator{}
	assert.Equal(t, 10*time.Minute, config.Load(v).JobTTL)
	assert.Empty(t, v.Missing())
	t.Setenv("JOB_TTL_SECONDS", "soon")
	v = &pkgconfig.Validator{}
	config.Load(v)
	assert.NotEmpty(t, v.Missing())
}

func TestLoad_RequiresTheAddressNamespaceAndSecrets(t *testing.T) {
	for _, key := range []string{"EXECUTION_CONTROLLER_ADDR", "K8S_NAMESPACE", "WORKER_IDENTITY_SECRET", "WORKER_REGISTRATION_SECRET", "JOB_SERVICE_ACCOUNT"} {
		t.Run(key, func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, "")
			v := &pkgconfig.Validator{}
			config.Load(v)
			assert.Contains(t, v.Missing(), key)
		})
	}
}

func TestLoad_RefusesABadAddressOrCapacity(t *testing.T) {
	setRequired(t)
	t.Setenv("EXECUTION_CONTROLLER_ADDR", "no-port")
	t.Setenv("WORKER_JOB_CAPACITY", "0")
	v := &pkgconfig.Validator{}
	config.Load(v)
	joined := strings.Join(v.Missing(), " ")
	assert.Contains(t, joined, "EXECUTION_CONTROLLER_ADDR")
	assert.Contains(t, joined, "WORKER_JOB_CAPACITY")
}

func TestLoad_RefusesAWorkerIDExecutionControllerWouldRefuse(t *testing.T) {
	for _, bad := range []string{"Worker", "-worker", "work_er", strings.Repeat("a", 64)} {
		setRequired(t)
		t.Setenv("WORKER_ID", bad)
		v := &pkgconfig.Validator{}
		config.Load(v)
		assert.Contains(t, strings.Join(v.Missing(), " "), "WORKER_ID", bad)
	}
}

// The chart's worker.id pattern and worker.jobCapacity range are the ones the
// worker accepts: a value the chart allowed but the worker refused would
// render and then stop the worker at startup.
func TestWorkerIDAndJobCapacityMatchTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					ID struct {
						Pattern string `json:"pattern"`
					} `json:"id"`
					JobCapacity struct {
						Minimum int `json:"minimum"`
						Maximum int `json:"maximum"`
					} `json:"jobCapacity"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	w := schema.Properties.Worker.Properties
	assert.Equal(t, config.WorkerIDPattern, w.ID.Pattern)
	assert.Equal(t, 1, w.JobCapacity.Minimum)
	assert.Equal(t, config.MaxJobCapacity, w.JobCapacity.Maximum)
}

// The worker dials execution-controller through the proxy HTTPS_PROXY (or
// https_proxy) names, unless NO_PROXY (or no_proxy) excludes the address;
// Proxy is that proxy's host:port, without any credentials, and empty when
// the worker dials directly.
func TestLoad_TheProxyForExecutionController(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"no proxy", nil, ""},
		{"HTTPS_PROXY", map[string]string{"HTTPS_PROXY": "http://proxy.acme.internal:3128"}, "proxy.acme.internal:3128"},
		{"https_proxy", map[string]string{"https_proxy": "http://proxy.acme.internal:3128"}, "proxy.acme.internal:3128"},
		{"no scheme means http", map[string]string{"HTTPS_PROXY": "proxy.acme.internal:3128"}, "proxy.acme.internal:3128"},
		{"credentials stay out", map[string]string{"HTTPS_PROXY": "http://user:secret@proxy.acme.internal:3128"}, "proxy.acme.internal:3128"}, //nolint:gosec // G101: a made-up password the test keeps out of Proxy
		{"NO_PROXY names the host", map[string]string{"HTTPS_PROXY": "http://proxy:3128", "NO_PROXY": "execution-controller"}, ""},
		{"no_proxy names a domain", map[string]string{"HTTPS_PROXY": "http://proxy:3128", "no_proxy": ".svc,execution-controller"}, ""},
		{"NO_PROXY names another host", map[string]string{"HTTPS_PROXY": "http://proxy:3128", "NO_PROXY": "minio"}, "proxy:3128"},
		{"HTTP_PROXY alone is not followed", map[string]string{"HTTP_PROXY": "http://proxy:3128"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			t.Setenv("HTTP_PROXY", "")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			v := &pkgconfig.Validator{}
			cfg := config.Load(v)
			assert.Empty(t, v.Missing())
			assert.Equal(t, tc.want, cfg.Proxy)
		})
	}
}

// gRPC tunnels only through a plain http:// proxy with CONNECT, and dials the
// proxy at port 443 when its URL names none; a proxy it would misuse, and one
// Go would silently ignore, stop the worker at startup instead. The message
// never repeats the setting, which may carry a password.
func TestLoad_RefusesAProxyTheWorkerCannotTunnelThrough(t *testing.T) {
	for _, bad := range []string{"https://user:secret@proxy:3128", "socks5://user:secret@proxy:1080",
		"http://user:secret@proxy", "http://user:secret@pro xy:3128", "http://user:secret@proxy:3128/path",
		"http://user:secret@proxy:3128?debug", "http://user:secret@proxy:65536", "http://user:secret@proxy:0"} {
		t.Run(bad, func(t *testing.T) {
			setRequired(t)
			t.Setenv("HTTPS_PROXY", bad)
			v := &pkgconfig.Validator{}
			config.Load(v)
			joined := strings.Join(v.Missing(), " ")
			assert.Contains(t, joined, "HTTPS_PROXY")
			assert.NotContains(t, joined, "secret")
		})
	}
}

// The chart's worker.proxy.httpsProxy pattern accepts exactly the proxies
// the worker accepts: one the chart allowed but the worker refused would
// render and then stop the worker at startup.
func TestTheProxyPatternMatchesTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					Proxy struct {
						Properties struct {
							HTTPSProxy struct {
								Pattern string `json:"pattern"`
							} `json:"httpsProxy"`
						} `json:"properties"`
					} `json:"proxy"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	pattern := schema.Properties.Worker.Properties.Proxy.Properties.HTTPSProxy.Pattern
	require.NotEmpty(t, pattern)
	chart := regexp.MustCompile(pattern)
	for _, value := range []string{"", "http://proxy:3128", "http://proxy.acme.internal:3128/", "http://user:pw@proxy:8080",
		"http://10.0.0.1:3128", "http://[fd00::1]:3128", "proxy:3128",
		"https://proxy:3128", "socks5://proxy:1080", "http://proxy", "http://proxy:3128/path", "http://pro xy:3128", "http://:3128",
		"http://proxy:3128?debug", "http://proxy:3128#frag", "http://pro?xy:3128", "http://proxy:0", "http://proxy:65535",
		"http://proxy:65536", "http://proxy:99999", "http://proxy:03128"} {
		setRequired(t)
		t.Setenv("HTTPS_PROXY", value)
		v := &pkgconfig.Validator{}
		config.Load(v)
		workerAccepts := len(v.Missing()) == 0
		assert.Equal(t, workerAccepts, chart.MatchString(value), "HTTPS_PROXY=%q: the worker accepts it: %t", value, workerAccepts)
	}
}
