package config_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/domain/imageref"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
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
	t.Setenv("WORKER_IMAGE", "ghcr.io/carolsimone/worker@sha256:77a1")
	t.Setenv("WORKER_FILE_URL", "http://worker.continuo.svc:8099")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v0.30.0@sha256:2c41")
	t.Setenv("CONTINUO_IMAGES", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.19.0@sha256:9d07")
	t.Setenv("WORKER_ALLOWED_IMAGES", "ghcr.io/carolsimone,acme")
	t.Setenv("WORKER_SECRET_ROLES", "")
	t.Setenv("WORKER_POLICY_CONFIGMAP", "continuo-worker-policy")
	t.Setenv("WORKER_SETTINGS_CONFIGMAP", "continuo-worker-settings")
	t.Setenv("WORKER_LOG_BUCKET", "acme-continuo-logs")
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.19.0@sha256:9d07")
	t.Setenv("WAREHOUSE_ENGINE", "postgres")
	t.Setenv("WORKER_JOB_NETWORK_POLICY", "on")
	t.Setenv("WORKER_POD_IP", "10.244.0.5")
	t.Setenv("WORKER_FILE_DIR_SIZE_LIMIT", "6Gi")
	for _, key := range []string{"WORKER_LOG_PREFIX", "S3_ENDPOINT_URL", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
		"AWS_ACCESS_KEY_ID_FILE", "AWS_SECRET_ACCESS_KEY_FILE"} {
		t.Setenv(key, "")
	}
	for _, key := range []string{"WORKER_MAX_DEADLINE_SECONDS", "WORKER_SCRATCH_SIZE_LIMIT", "WORKER_FILE_PORT", "WORKER_FILE_DIR", "WORKER_FILE_CACHE_BYTES", "WORKER_FILE_BUFFER_BYTES", "WORKER_FILE_STREAMS", "WORKER_MASK_PATTERNS"} {
		t.Setenv(key, "")
	}
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "WORKER_KUBE_CLIENT_QPS", "WORKER_KUBE_CLIENT_BURST"} {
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
	assert.Equal(t, "8099", cfg.FilePort)
	assert.Equal(t, "http://worker.continuo.svc:8099", cfg.FileURL)
	assert.Equal(t, "worker.continuo.svc:8099", cfg.FileAddress(), "the network policy check dials the file port at the URL's host:port")
	assert.Equal(t, "/worker-files", cfg.FileDir)
	assert.Equal(t, int64(2<<30), cfg.FileCacheBytes)
	assert.Equal(t, int64(1<<30), cfg.FileBufferBytes)
	assert.Equal(t, 8, cfg.FileStreams)
	assert.Equal(t, int64(6<<30), cfg.FileDirLimitBytes, "the file folder may hold 6 GiB, as WORKER_FILE_DIR_SIZE_LIMIT says")
	assert.Equal(t, []int{100, 200}, []int{cfg.KubeClientQPS, cfg.KubeClientBurst},
		"the Kubernetes client sends at most 100 requests a second, 200 at once, not client-go's 5 and 10")
	assert.Equal(t, []string{"ghcr.io/carolsimone", "acme"}, cfg.Rules.AllowedImages)
	assert.Equal(t, uint32(612000), cfg.Rules.MaxDeadlineSeconds, "the longest deadline continuo writes: a week and two hours")
	assert.Equal(t, int64(10<<30), cfg.ScratchSizeLimitBytes, "each scratch folder may hold 10 GiB")
	assert.Equal(t, objectstore.Config{Bucket: "acme-continuo-logs", Region: "us-east-1"}, cfg.LogStore,
		"AWS S3, signed by the default credential chain")
	assert.Equal(t, "continuo-logs", cfg.LogPrefix)
	assert.True(t, cfg.JobNetworkPolicy)
	assert.Equal(t, "10.244.0.5", cfg.PodIP)
}

// The Job network policy is on or off, as the install says; while it is on,
// the worker needs its pod's address, where the network policy check tries
// its status port.
func TestLoad_ReadsTheJobNetworkPolicySetting(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_JOB_NETWORK_POLICY", "off")
	t.Setenv("WORKER_POD_IP", "")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing(), "with the policy off the pod's address is not needed")
	assert.False(t, cfg.JobNetworkPolicy)

	t.Setenv("WORKER_JOB_NETWORK_POLICY", "on")
	t.Setenv("WORKER_POD_IP", "fd00:10:244::5")
	v = &pkgconfig.Validator{}
	cfg = config.Load(v)
	assert.Empty(t, v.Missing())
	assert.True(t, cfg.JobNetworkPolicy)
	assert.Equal(t, "fd00:10:244::5", cfg.PodIP)
}

func TestLoad_RefusesAJobNetworkPolicySettingItCannotUse(t *testing.T) {
	for _, tc := range []struct{ policy, podIP, want string }{
		{"", "10.244.0.5", "WORKER_JOB_NETWORK_POLICY"},
		{"yes", "10.244.0.5", `WORKER_JOB_NETWORK_POLICY (invalid value "yes": expected on or off)`},
		{"on", "", `WORKER_POD_IP (required while WORKER_JOB_NETWORK_POLICY is on: the pod's address, from the downward API's status.podIP)`},
		{"on", "worker-0", `WORKER_POD_IP (invalid value "worker-0": expected the pod's IP address)`},
	} {
		t.Run(tc.policy+"/"+tc.podIP, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_JOB_NETWORK_POLICY", tc.policy)
			t.Setenv("WORKER_POD_IP", tc.podIP)
			v := &pkgconfig.Validator{}
			config.Load(v)
			assert.Equal(t, []string{tc.want}, v.Missing())
		})
	}
}

// The customer's bucket: its name, the folder of the logs in it, the
// endpoint of an S3-compatible store and the two keys, read as the standard
// variables or from the files they name.
func TestLoad_ReadsTheLogBucket(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_LOG_PREFIX", "/teams/data/continuo/")
	t.Setenv("S3_ENDPOINT_URL", "http://minio.acme.internal:9000")
	t.Setenv("AWS_DEFAULT_REGION", "eu-central-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAACME")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, objectstore.Config{EndpointURL: "http://minio.acme.internal:9000", Region: "eu-central-1",
		Bucket: "acme-continuo-logs", AccessKeyID: "AKIAACME", SecretAccessKey: "secret"}, cfg.LogStore)
	assert.Equal(t, "teams/data/continuo", cfg.LogPrefix)
}

// A worker with no bucket, a bucket that is no bucket name, a prefix that
// climbs out of its folder, or one key without the other, does not start,
// naming the variable.
func TestLoad_RefusesALogBucketItCannotUse(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"WORKER_LOG_BUCKET", ""},
		{"WORKER_LOG_BUCKET", "s3://acme-continuo-logs"},
		{"WORKER_LOG_BUCKET", "acme/logs"},
		{"WORKER_LOG_PREFIX", "logs/../../other"},
		{"AWS_ACCESS_KEY_ID", "AKIAACME"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			setRequired(t)
			t.Setenv(tc.key, tc.value)
			v := &pkgconfig.Validator{}
			config.Load(v)
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], tc.key), v.Missing()[0])
		})
	}
}

// The recipe rules' settings: the repositories images may come from, the
// longest deadline and the size of each scratch folder.
func TestLoad_ReadsTheRecipeRules(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_ALLOWED_IMAGES", " registry.acme.com , ,localhost:5001,docker.io/library ")
	t.Setenv("WORKER_MAX_DEADLINE_SECONDS", "7200")
	t.Setenv("WORKER_SCRATCH_SIZE_LIMIT", "512Mi")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, []string{"registry.acme.com", "localhost:5001", "docker.io/library"}, cfg.Rules.AllowedImages)
	assert.Equal(t, uint32(7200), cfg.Rules.MaxDeadlineSeconds)
	assert.Equal(t, int64(512<<20), cfg.ScratchSizeLimitBytes)
}

// A recipe rule the worker cannot apply stops it at startup, naming the
// variable: no allowed repository, an entry that is no repository, a
// deadline outside 60 to 612000 seconds, or a size that is no Kubernetes
// quantity or lies outside 64Mi to 1Ti.
func TestLoad_RefusesRecipeRulesTheWorkerCannotApply(t *testing.T) {
	for name, tc := range map[string]struct{ key, value string }{
		"no repository":          {"WORKER_ALLOWED_IMAGES", " , "},
		"a tag":                  {"WORKER_ALLOWED_IMAGES", "ghcr.io/acme/sales:v1"},
		"a digest":               {"WORKER_ALLOWED_IMAGES", "ghcr.io/acme/sales@sha256:9d07"},
		"a scheme":               {"WORKER_ALLOWED_IMAGES", "https://ghcr.io/acme"},
		"a deadline too short":   {"WORKER_MAX_DEADLINE_SECONDS", "59"},
		"a deadline too long":    {"WORKER_MAX_DEADLINE_SECONDS", "612001"},
		"no quantity":            {"WORKER_SCRATCH_SIZE_LIMIT", "ten gigs"},
		"a folder too small":     {"WORKER_SCRATCH_SIZE_LIMIT", "63Mi"},
		"a folder too large":     {"WORKER_SCRATCH_SIZE_LIMIT", "2Ti"},
		"a folder 1Mi too large": {"WORKER_SCRATCH_SIZE_LIMIT", "1048577Mi"},
		"a folder 1Gi too large": {"WORKER_SCRATCH_SIZE_LIMIT", "1025Gi"},
		"a fraction of one byte": {"WORKER_SCRATCH_SIZE_LIMIT", "100m"},
	} {
		t.Run(name, func(t *testing.T) {
			setRequired(t)
			t.Setenv(tc.key, tc.value)
			v := &pkgconfig.Validator{}
			config.Load(v)
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], tc.key), v.Missing()[0])
		})
	}
	setRequired(t)
	t.Setenv("WORKER_ALLOWED_IMAGES", "")
	v := &pkgconfig.Validator{}
	config.Load(v)
	assert.Contains(t, v.Missing(), "WORKER_ALLOWED_IMAGES", "the repositories are required")
}

// A scratch folder may hold exactly 64Mi or exactly 1Ti, the two ends of
// the range the worker and the chart accept.
func TestLoad_AcceptsAScratchSizeLimitAtEitherEnd(t *testing.T) {
	for value, bytes := range map[string]int64{"64Mi": 64 << 20, "1Ti": 1 << 40, "1024Gi": 1 << 40, "1048576Mi": 1 << 40} {
		t.Run(value, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_SCRATCH_SIZE_LIMIT", value)
			v := &pkgconfig.Validator{}
			cfg := config.Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, bytes, cfg.ScratchSizeLimitBytes)
		})
	}
}

// WORKER_SECRET_ROLES maps each project's roles: a role with keys gets only
// those keys of its Secret, each as its environment name, in name order, and
// its plain values; an api_secret list names the API Secrets the project's
// nodes may name.
func TestLoad_ReadsTheSecretRoles(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_SECRET_ROLES", `{
	  "sales": {
	    "warehouse": {"secret": "warehouse-sales"},
	    "warehouse_verify": {"secret": "warehouse-verify-sales"},
	    "csv_source": {"secret": "job-s3",
	      "keys": {"AWS_SECRET_ACCESS_KEY": "secret-access-key", "AWS_ACCESS_KEY_ID": "access-key-id"},
	      "values": {"S3_ENDPOINT_URL": "https://s3.example.com", "AWS_DEFAULT_REGION": "eu-central-1"}},
	    "api_secret": ["continuo-api-fx"]
	  },
	  "finance": {"warehouse": {"secret": "warehouse-finance"}}
	}`)
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, secretroles.Map{
		"sales": {
			Roles: map[model.SecretRole]secretroles.Mapping{
				model.SecretRoleWarehouse:       {Secret: "warehouse-sales"},
				model.SecretRoleWarehouseVerify: {Secret: "warehouse-verify-sales"},
				model.SecretRoleCSVSource: {Secret: "job-s3",
					Keys: []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"},
						{Env: "AWS_SECRET_ACCESS_KEY", Key: "secret-access-key"}},
					Values: []secretroles.Value{{Env: "AWS_DEFAULT_REGION", Value: "eu-central-1"},
						{Env: "S3_ENDPOINT_URL", Value: "https://s3.example.com"}}},
			},
			APISecrets: []string{"continuo-api-fx"},
		},
		"finance": {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: {Secret: "warehouse-finance"}}},
	}, cfg.Rules.SecretRoles)
}

// With no WORKER_SECRET_ROLES the worker maps no role, so it refuses every
// recipe that names one, and starts.
func TestLoad_WithNoSecretRolesMapsNoRole(t *testing.T) {
	for _, value := range []string{"", "{}", "  "} {
		setRequired(t)
		t.Setenv("WORKER_SECRET_ROLES", value)
		v := &pkgconfig.Validator{}
		cfg := config.Load(v)
		require.Empty(t, v.Missing())
		assert.Empty(t, cfg.Rules.SecretRoles)
	}
}

// A mapping the worker cannot apply stops it at startup, naming
// WORKER_SECRET_ROLES.
func TestLoad_RefusesSecretRolesTheWorkerCannotApply(t *testing.T) {
	for name, value := range map[string]string{ //nolint:gosec // G101: settings that name Secrets and keys, never a value
		"no JSON":                             `warehouse=continuo-warehouse`,
		"a list":                              `[]`,
		"a project with no name":              `{"": {"warehouse": {"secret": "w"}}}`,
		"an unknown role":                     `{"sales": {"admin": {"secret": "w"}}}`,
		"a role with no Secret":               `{"sales": {"warehouse": {}}}`,
		"a Secret that is no name":            `{"sales": {"warehouse": {"secret": "Warehouse_Sales"}}}`,
		"an unknown field":                    `{"sales": {"warehouse": {"secret": "w", "secrets": ["x"]}}}`,
		"a key with no environment":           `{"sales": {"warehouse": {"secret": "s", "keys": {"": "k"}}}}`,
		"an environment that is no name":      `{"sales": {"warehouse": {"secret": "s", "keys": {"1KEY": "k"}}}}`,
		"a key with no key name":              `{"sales": {"warehouse": {"secret": "s", "keys": {"KEY": ""}}}}`,
		"a key that is no Secret key":         `{"sales": {"warehouse": {"secret": "s", "keys": {"KEY": "a/b"}}}}`,
		"a value that is no name":             `{"sales": {"warehouse": {"secret": "s", "values": {"A-B": "v"}}}}`,
		"one environment twice":               `{"sales": {"warehouse": {"secret": "s", "keys": {"KEY": "k"}, "values": {"KEY": "v"}}}}`,
		"a csv_source with no keys":           `{"sales": {"csv_source": {"secret": "s", "values": {"S3_ENDPOINT_URL": "http://minio:9000"}}}}`,
		"an api_secret outside continuo-api-": `{"sales": {"api_secret": ["continuo-warehouse"]}}`,
		"an api_secret that is no list":       `{"sales": {"api_secret": "continuo-api-fx"}}`,
		"an api_secret mapped as a role":      `{"sales": {"api_secret": {"secret": "continuo-api-fx"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_SECRET_ROLES", value)
			v := &pkgconfig.Validator{}
			config.Load(v)
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], "WORKER_SECRET_ROLES"), v.Missing()[0])
		})
	}
}

func TestLoad_ReadsTheFileSettings(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_FILE_PORT", "9000")
	t.Setenv("WORKER_FILE_URL", "http://10.96.0.12:9000/")
	t.Setenv("WORKER_FILE_DIR", "/data")
	t.Setenv("WORKER_FILE_CACHE_BYTES", "1073741824")
	t.Setenv("WORKER_FILE_BUFFER_BYTES", "536870912")
	t.Setenv("WORKER_FILE_STREAMS", "32")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, []any{"9000", "http://10.96.0.12:9000", "10.96.0.12:9000", "/data", int64(1 << 30), int64(512 << 20), 32},
		[]any{cfg.FilePort, cfg.FileURL, cfg.FileAddress(), cfg.FileDir, cfg.FileCacheBytes, cfg.FileBufferBytes, cfg.FileStreams})
}

// The request rate limit of the worker's Kubernetes client comes from
// WORKER_KUBE_CLIENT_QPS and WORKER_KUBE_CLIENT_BURST.
func TestLoad_ReadsTheKubernetesClientRateLimit(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_KUBE_CLIENT_QPS", "80")
	t.Setenv("WORKER_KUBE_CLIENT_BURST", "80")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, []int{80, 80}, []int{cfg.KubeClientQPS, cfg.KubeClientBurst}, "a burst equal to the QPS is allowed")
	assert.InDelta(t, 8, cfg.CleanupRate(), 0.001, "the deletes of finished Jobs take a tenth of the QPS")
}

// A rate limit out of its range or no whole number, and a burst below the
// QPS, stop the worker, naming the variable and nothing else.
func TestLoad_RefusesAKubernetesClientRateLimitItCannotUse(t *testing.T) {
	for _, tc := range []struct {
		name, qps, burst, refused string
	}{
		{"QPS zero", "0", "", "WORKER_KUBE_CLIENT_QPS"},
		{"QPS above its range", "1001", "2000", "WORKER_KUBE_CLIENT_QPS"},
		{"QPS no number", "fast", "", "WORKER_KUBE_CLIENT_QPS"},
		{"QPS no whole number", "2.5", "", "WORKER_KUBE_CLIENT_QPS"},
		{"burst zero", "", "0", "WORKER_KUBE_CLIENT_BURST"},
		{"burst above its range", "", "2001", "WORKER_KUBE_CLIENT_BURST"},
		{"burst no whole number", "", "1e3", "WORKER_KUBE_CLIENT_BURST"},
		{"burst below the QPS", "100", "50", "WORKER_KUBE_CLIENT_BURST"},
		{"QPS above the default burst", "300", "", "WORKER_KUBE_CLIENT_BURST"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_KUBE_CLIENT_QPS", tc.qps)
			t.Setenv("WORKER_KUBE_CLIENT_BURST", tc.burst)
			v := &pkgconfig.Validator{}
			config.Load(v)
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], tc.refused+" "), "%q names %s", v.Missing()[0], tc.refused)
		})
	}
}

func TestLoad_RefusesFileSettingsTheWorkerCannotUse(t *testing.T) {
	for key, bad := range map[string]string{
		"WORKER_FILE_PORT":         "0",
		"WORKER_FILE_URL":          "https://worker:8098",
		"WORKER_FILE_CACHE_BYTES":  "1000",
		"WORKER_FILE_BUFFER_BYTES": "1000",
		"WORKER_FILE_STREAMS":      "0",
	} {
		t.Run(key, func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, bad)
			v := &pkgconfig.Validator{}
			config.Load(v)
			assert.Contains(t, strings.Join(v.Missing(), " "), key)
		})
	}
	for _, bad := range []string{"worker:8098", "http://worker", "http://worker:8098/files", "http://u:p@worker:8098"} {
		setRequired(t)
		t.Setenv("WORKER_FILE_URL", bad)
		v := &pkgconfig.Validator{}
		config.Load(v)
		assert.Contains(t, strings.Join(v.Missing(), " "), "WORKER_FILE_URL", bad)
	}
}

// WORKER_FILE_DIR_SIZE_LIMIT is the file folder's limit, a Kubernetes
// quantity of whole bytes, read as Kubernetes reads the size limit of the
// folder's emptyDir.
func TestLoad_ReadsTheFileFolderLimit(t *testing.T) {
	for value, bytes := range map[string]int64{"6Gi": 6 << 30, "512Mi": 512 << 20, "1Ti": 1 << 40, "06Gi": 6 << 30, "6442450944": 6 << 30, "8G": 8_000_000_000} {
		t.Run(value, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_FILE_CACHE_BYTES", strconv.Itoa(config.MinFileCacheBytes))
			t.Setenv("WORKER_FILE_DIR_SIZE_LIMIT", value)
			v := &pkgconfig.Validator{}
			cfg := config.Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, bytes, cfg.FileDirLimitBytes)
		})
	}
}

// A worker with no limit for its file folder, or one it cannot read as a
// whole, positive number of bytes, stops at startup naming the variable: it
// could not tell how full the folder is.
func TestLoad_RefusesAFileFolderLimitItCannotRead(t *testing.T) {
	for name, value := range map[string]string{
		"missing":                "",
		"no quantity":            "six gigs",
		"zero":                   "0Gi",
		"below zero":             "-1Gi",
		"a fraction of one byte": "100m",
		"more than int64 holds":  "9223372036854775808",
	} {
		t.Run(name, func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_FILE_DIR_SIZE_LIMIT", value)
			v := &pkgconfig.Validator{}
			config.Load(v)
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], "WORKER_FILE_DIR_SIZE_LIMIT"), v.Missing()[0])
		})
	}
}

// Every value the chart's schema accepts for worker.files.diskSizeLimit, which
// both charts pass to the worker as WORKER_FILE_DIR_SIZE_LIMIT and to the
// folder's emptyDir as its size limit, is one the worker reads, and the one
// the worker refuses, zero, the schema refuses too.
func TestTheChartsFileFolderLimitIsOneTheWorkerReads(t *testing.T) {
	for _, chart := range []string{"continuo", "continuo-worker"} {
		t.Run(chart, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", chart, "values.schema.json")) //nolint:gosec // G304: chart is one of the two fixed chart folders above
			require.NoError(t, err)
			var schema struct {
				Properties struct {
					Worker struct {
						Properties struct {
							Files struct {
								Properties struct {
									DiskSizeLimit struct {
										Pattern string `json:"pattern"`
									} `json:"diskSizeLimit"`
								} `json:"properties"`
							} `json:"files"`
						} `json:"properties"`
					} `json:"worker"`
				} `json:"properties"`
			}
			require.NoError(t, json.Unmarshal(raw, &schema))
			pattern := regexp.MustCompile(schema.Properties.Worker.Properties.Files.Properties.DiskSizeLimit.Pattern)

			values, err := os.ReadFile(filepath.Join("..", "..", "deploy", chart, "values.yaml")) //nolint:gosec // G304: chart is one of the two fixed chart folders above
			require.NoError(t, err)
			chartDefault := regexp.MustCompile(`(?m)^    diskSizeLimit: (\S+)$`).FindSubmatch(values)
			require.NotNil(t, chartDefault, "values.yaml sets worker.files.diskSizeLimit")

			// A value past what int64 holds, which the schema bounds no more than
			// Kubernetes does, reads as the largest quantity, as Kubernetes
			// reads the emptyDir's size limit.
			for value, bytes := range map[string]int64{string(chartDefault[1]): 6 << 30, "1Gi": 1 << 30, "06Gi": 6 << 30, "102400Ki": 100 << 20, "1Ti": 1 << 40, "1048576Ti": 1 << 60, "99999999999999Ti": math.MaxInt64} {
				require.True(t, pattern.MatchString(value), "the schema accepts %s", value)
				setRequired(t)
				t.Setenv("WORKER_FILE_CACHE_BYTES", strconv.Itoa(config.MinFileCacheBytes))
				t.Setenv("WORKER_FILE_DIR_SIZE_LIMIT", value)
				v := &pkgconfig.Validator{}
				cfg := config.Load(v)
				require.Empty(t, v.Missing(), value)
				assert.Equal(t, bytes, cfg.FileDirLimitBytes, value)
			}
			for _, value := range []string{"0Gi", "0Ki", "00Mi"} {
				assert.False(t, pattern.MatchString(value), "the schema refuses %s, which the worker refuses", value)
			}
		})
	}
}

// The copies of inputs the worker keeps (WORKER_FILE_CACHE_BYTES) stay below
// 75% of its file folder's limit, the share under which a full folder has room
// again: the cache gives back room only when it writes a new copy, which a
// worker that takes no Run never does, so a cache of 75% or more could keep
// the worker from work for good. A worker given such a cache stops at
// startup, naming the setting.
func TestLoad_RefusesACacheThatCouldKeepTheFileFolderFull(t *testing.T) {
	for cache, refused := range map[int64]bool{
		75 * (6 << 30) / 100:     true,
		5 << 30:                  true,
		75*(6<<30)/100 - 1:       false,
		config.MinFileCacheBytes: false,
	} {
		t.Run(strconv.FormatInt(cache, 10), func(t *testing.T) {
			setRequired(t)
			t.Setenv("WORKER_FILE_CACHE_BYTES", strconv.FormatInt(cache, 10))
			v := &pkgconfig.Validator{}
			config.Load(v)
			if !refused {
				assert.Empty(t, v.Missing())
				return
			}
			require.Len(t, v.Missing(), 1)
			assert.True(t, strings.HasPrefix(v.Missing()[0], "WORKER_FILE_CACHE_BYTES"), v.Missing()[0])
			assert.Contains(t, v.Missing()[0], "WORKER_FILE_DIR_SIZE_LIMIT")
		})
	}
}

// The chart refuses to render a cache of 75% or more of the file folder's
// limit, the share the worker refuses, so it never renders a worker that
// stops at startup.
func TestTheChartsCacheShareIsTheWorkers(t *testing.T) {
	helpers, err := os.ReadFile("../../deploy/continuo/charts/continuo-lib/templates/_worker.tpl")
	require.NoError(t, err)
	define := regexp.MustCompile(`(?s)\{\{- define "continuo\.worker\.fileDiskSizeLimit" -\}\}(.*?)\{\{- end -\}\}\n`).FindSubmatch(helpers)
	require.NotNil(t, define, "continuo-lib's _worker.tpl defines continuo.worker.fileDiskSizeLimit")
	share := regexp.MustCompile(`\(ge \(mul \$cache 100\) \(mul \$bytes ([0-9]+)\)\)`).FindSubmatch(define[1])
	require.NotNil(t, share, "the helper refuses a cache of a share of the limit or more")
	assert.Equal(t, strconv.Itoa(filefolder.RoomPercent), string(share[1]), "the chart's share is the worker's")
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
	for _, key := range []string{"EXECUTION_CONTROLLER_ADDR", "K8S_NAMESPACE", "WORKER_IDENTITY_SECRET", "WORKER_REGISTRATION_SECRET",
		"JOB_SERVICE_ACCOUNT", "WORKER_IMAGE", "WORKER_FILE_URL", "CONTINUO_DBT_IMAGE", "CONTINUO_IMAGES", "WORKER_ALLOWED_IMAGES"} {
		t.Run(key, func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, "")
			v := &pkgconfig.Validator{}
			config.Load(v)
			assert.Contains(t, v.Missing(), key)
		})
	}
}

// continuo's own images reach the worker's rules: the continuo-dbt image
// whose install step is the worker's own copy of the program, and the images
// that read a file continuo's side wrote only as data, a comma-separated list.
func TestLoad_ReadsContinuosOwnImages(t *testing.T) {
	setRequired(t)
	t.Setenv("CONTINUO_IMAGES", " ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07 ,,ghcr.io/carolsimone/continuo-python-runtime-trino@sha256:7e01")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, "ghcr.io/carolsimone/continuo-dbt:v0.30.0@sha256:2c41", cfg.Rules.ContinuoDbt)
	assert.Equal(t, []string{"ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07",
		"ghcr.io/carolsimone/continuo-python-runtime-trino@sha256:7e01"}, cfg.Rules.ContinuoImages)

	t.Setenv("CONTINUO_IMAGES", " , ")
	v = &pkgconfig.Validator{}
	config.Load(v)
	assert.Contains(t, v.Missing(), "CONTINUO_IMAGES", "a list that names no image")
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

// The chart's worker.files ranges are the ones the worker accepts, and its
// defaults the worker's own: a value the chart allowed but the worker refused
// would render and then stop the worker at startup.
func TestTheFileSettingsMatchTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	type bounds struct {
		Minimum int64 `json:"minimum"`
		Maximum int64 `json:"maximum"`
	}
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					Files struct {
						Properties struct {
							CacheBytes  bounds `json:"cacheBytes"`
							BufferBytes bounds `json:"bufferBytes"`
							Streams     bounds `json:"streams"`
						} `json:"properties"`
					} `json:"files"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	f := schema.Properties.Worker.Properties.Files.Properties
	assert.Equal(t, bounds{config.MinFileCacheBytes, config.MaxFileCacheBytes}, f.CacheBytes)
	assert.Equal(t, bounds{config.MinFileBufferBytes, config.MaxFileBufferBytes}, f.BufferBytes)
	assert.Equal(t, bounds{1, config.MaxFileStreams}, f.Streams)

	values, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.yaml"))
	require.NoError(t, err)
	setRequired(t)
	cfg := config.Load(&pkgconfig.Validator{})
	assert.Contains(t, string(values), "    cacheBytes: "+strconv.FormatInt(cfg.FileCacheBytes, 10)+"\n")
	assert.Contains(t, string(values), "    bufferBytes: "+strconv.FormatInt(cfg.FileBufferBytes, 10)+"\n")
	assert.Contains(t, string(values), "    streams: "+strconv.Itoa(cfg.FileStreams)+"\n")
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

// The chart's values.schema.json accepts a worker.recipes.allowedImages entry
// exactly when the worker accepts it as a WORKER_ALLOWED_IMAGES entry
// (imageref.ValidRepository), and the chart checks the two repositories it adds
// itself (continuo's own and the team image prefix) with the same pattern, so
// no install renders a value that stops the worker at startup. The examples follow each branch of both checks: a host
// alone, with a port and with a path; a Docker Hub namespace alone, where a
// single word may hold dots, and with a path, where its first part may not;
// localhost; a trailing slash; and every character or form one side's
// pattern admits that the other may refuse.
func TestTheChartAcceptsExactlyTheAllowedImagesTheWorkerAccepts(t *testing.T) {
	pattern := chartRecipes(t).AllowedImages.Items.Pattern
	require.NotEmpty(t, pattern)
	chart := regexp.MustCompile(pattern)
	helpers, err := os.ReadFile("../../deploy/continuo/charts/continuo-lib/templates/_worker.tpl")
	require.NoError(t, err)
	_, defined, found := strings.Cut(string(helpers), "{{- define \"continuo.worker.repositoryPattern\" -}}\n")
	require.True(t, found, "continuo-lib's _worker.tpl defines continuo.worker.repositoryPattern")
	defined, _, _ = strings.Cut(defined, "\n{{- end -}}")
	assert.Equal(t, pattern, defined, "the chart checks the repositories it adds itself with the schema's pattern")

	for _, entry := range []string{
		"ghcr.io", "ghcr.io/", "ghcr.io/acme", "ghcr.io/acme/team", "ghcr.io/acme/", "GHCR.IO/acme", "ghcr.io/Acme",
		"registry.acme.com:5000", "registry.acme.com:5000/sales", "localhost", "localhost:5001", "localhost:5001/x",
		"Localhost", "1.2.3.4:5000/x", "acme", "acme/", "acme/team", "acme_x", "acme__x", "acme---x", "acme._x",
		"a_b.io", "a_b.io/team", "acme.io", "acme.io/a.b", "Acme", "acme-", "-acme", "acme..io", "acme.-io",
		"acme-.io", "a:b", "acme//", "ghcr.io//acme", "ghcr.io//", "https://ghcr.io/acme", "ghcr.io/acme:v1",
		"ghcr.io/acme@sha256:9d07", "ghcr.io/ac me", "ghcr.io/acme?x", "ghcr.io/acme#x", "", "/", "docker.io/library",
		"index.docker.io/library", "ghcr.io:/acme", "ghcr.io:0/acme", "ghcr.io:65536/acme",
	} {
		assert.Equal(t, imageref.ValidRepository(entry), chart.MatchString(entry), "%q", entry)
	}
}

// recipesSchema is what the chart's values.schema.json says of the worker's
// recipe rules (worker.recipes) that the worker's settings must agree with.
type recipesSchema struct {
	AllowedImages struct {
		Items struct {
			Pattern string `json:"pattern"`
		} `json:"items"`
	} `json:"allowedImages"`
	MaxDeadlineSeconds struct {
		Maximum uint32 `json:"maximum"`
	} `json:"maxDeadlineSeconds"`
}

// chartRecipes reads worker.recipes from the chart's values.schema.json.
func chartRecipes(t *testing.T) recipesSchema {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/continuo/values.schema.json")
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Worker struct {
				Properties struct {
					Recipes struct {
						Properties recipesSchema `json:"properties"`
					} `json:"recipes"`
				} `json:"properties"`
			} `json:"worker"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	return schema.Properties.Worker.Properties.Recipes.Properties
}

// The largest deadline cap the worker accepts is the chart's: its default and
// the maximum of worker.recipes.maxDeadlineSeconds, so the chart neither
// renders a cap the worker refuses nor stops short of the longest deadline
// execution-controller writes, a week and two hours.
func TestTheLargestDeadlineCapIsTheCharts(t *testing.T) {
	assert.Equal(t, uint32(612000), config.LargestDeadlineCap)
	assert.Equal(t, config.LargestDeadlineCap, chartRecipes(t).MaxDeadlineSeconds.Maximum)
	values, err := os.ReadFile("../../deploy/continuo/values.yaml")
	require.NoError(t, err)
	assert.Contains(t, string(values), "    maxDeadlineSeconds: "+strconv.FormatUint(uint64(config.LargestDeadlineCap), 10)+"\n",
		"the chart's default is the largest cap")
}

// The chart's worker.recipes.scratchSizeLimit is checked against the range
// the worker accepts (continuo.worker.scratchSizeLimit in the library chart
// continuo-lib's _worker.tpl, which both charts render the worker from, in
// Mi), and its default, in the helper and in values.yaml, is the worker's own
// default, so the chart renders no limit the worker refuses at startup and an
// unset key means the same size on both sides.
func TestTheChartsScratchSizeLimitIsTheWorkers(t *testing.T) {
	helpers, err := os.ReadFile("../../deploy/continuo/charts/continuo-lib/templates/_worker.tpl")
	require.NoError(t, err)
	define := regexp.MustCompile(`(?s)\{\{- define "continuo\.worker\.scratchSizeLimit" -\}\}(.*?)\{\{- end -\}\}\n\n`).FindSubmatch(helpers)
	require.NotNil(t, define, "continuo-lib's _worker.tpl defines continuo.worker.scratchSizeLimit")
	bounds := regexp.MustCompile(`\(lt \$mi ([0-9]+)\) \(gt \$mi ([0-9]+)\)`).FindSubmatch(define[1])
	require.NotNil(t, bounds, "the helper checks the limit's range in Mi")
	lower, err := strconv.ParseInt(string(bounds[1]), 10, 64)
	require.NoError(t, err)
	upper, err := strconv.ParseInt(string(bounds[2]), 10, 64)
	require.NoError(t, err)
	assert.Equal(t, int64(config.MinScratchSizeLimit), lower<<20, "the chart's smallest limit is the worker's")
	assert.Equal(t, int64(config.MaxScratchSizeLimit), upper<<20, "the chart's largest limit is the worker's")

	helperDefault := regexp.MustCompile(`dig "recipes" "scratchSizeLimit" "([^"]+)"`).FindSubmatch(define[1])
	require.NotNil(t, helperDefault, "the helper names its default")
	values, err := os.ReadFile("../../deploy/continuo/values.yaml")
	require.NoError(t, err)
	valuesDefault := regexp.MustCompile(`(?m)^    scratchSizeLimit: (\S+)$`).FindSubmatch(values)
	require.NotNil(t, valuesDefault, "values.yaml sets worker.recipes.scratchSizeLimit")
	assert.Equal(t, string(helperDefault[1]), string(valuesDefault[1]), "the helper's default is values.yaml's")

	setRequired(t)
	workerDefault := config.Load(&pkgconfig.Validator{}).ScratchSizeLimitBytes
	t.Setenv("WORKER_SCRATCH_SIZE_LIMIT", string(valuesDefault[1]))
	v := &pkgconfig.Validator{}
	chartDefault := config.Load(v).ScratchSizeLimitBytes
	require.Empty(t, v.Missing())
	assert.Equal(t, workerDefault, chartDefault, "the chart's default is the worker's")
}

// A node's longest declared timeout, which topology-controller allows
// (MAX_TIMEOUT_MINUTES in topology-controller/domain/node_timeout.py), is the
// longest a container may run that the worker's largest deadline cap counts
// on (pkgconfig.MaxTaskTimeout), so no node's Job is refused
// deadline_over_cap at the chart's default.
func TestANodesLongestTimeoutIsTheTaskTimeoutTheDeadlineCapCounts(t *testing.T) {
	raw, err := os.ReadFile("../../topology-controller/domain/node_timeout.py")
	require.NoError(t, err)
	m := regexp.MustCompile(`(?m)^MAX_TIMEOUT_MINUTES = ([0-9_]+)`).FindSubmatch(raw)
	require.NotNil(t, m, "node_timeout.py names MAX_TIMEOUT_MINUTES")
	minutes, err := strconv.Atoi(strings.ReplaceAll(string(m[1]), "_", ""))
	require.NoError(t, err)
	assert.Equal(t, pkgconfig.MaxTaskTimeout, time.Duration(minutes)*time.Minute)
}

// The worker reads the customer's policy file from the ConfigMap
// WORKER_POLICY_CONFIGMAP names, a setting every install sets: with none it
// stops at startup, naming the variable.
func TestLoad_TheNameOfThePolicyConfigMapIsRequired(t *testing.T) {
	setRequired(t)
	v := &pkgconfig.Validator{}
	assert.Equal(t, "continuo-worker-policy", config.Load(v).PolicyConfigMap)
	assert.Empty(t, v.Missing())

	t.Setenv("WORKER_POLICY_CONFIGMAP", "")
	v = &pkgconfig.Validator{}
	config.Load(v)
	assert.Contains(t, v.Missing(), "WORKER_POLICY_CONFIGMAP")
}

// The worker reads the customer's pause switch from the ConfigMap
// WORKER_SETTINGS_CONFIGMAP names, a setting every install sets: with none it
// stops at startup, naming the variable.
func TestLoad_TheNameOfTheSettingsConfigMapIsRequired(t *testing.T) {
	setRequired(t)
	v := &pkgconfig.Validator{}
	assert.Equal(t, "continuo-worker-settings", config.Load(v).SettingsConfigMap)
	assert.Empty(t, v.Missing())

	t.Setenv("WORKER_SETTINGS_CONFIGMAP", "")
	v = &pkgconfig.Validator{}
	config.Load(v)
	assert.Contains(t, v.Missing(), "WORKER_SETTINGS_CONFIGMAP")
}

// WORKER_MASK_PATTERNS is a JSON list of Go regular expressions, the extra
// patterns mask masks in each container with a role; unset or an empty list
// sets none.
func TestLoad_ReadsTheExtraMaskingPatterns(t *testing.T) {
	setRequired(t)
	t.Setenv("WORKER_MASK_PATTERNS", `["tok-[0-9a-f]{32}", "acct=\\d+"]`)
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, []string{"tok-[0-9a-f]{32}", `acct=\d+`}, cfg.MaskPatterns)

	for _, unset := range []string{"", "[]"} {
		setRequired(t)
		t.Setenv("WORKER_MASK_PATTERNS", unset)
		v = &pkgconfig.Validator{}
		cfg = config.Load(v)
		require.Empty(t, v.Missing())
		assert.Empty(t, cfg.MaskPatterns, "%q sets no pattern", unset)
	}
}

// A pattern mask could not honour stops the worker at start-up, naming the
// setting: one that does not compile, one that matches an empty text (it
// would mask between every two characters), or a value that is no JSON list
// of texts.
func TestLoad_RefusesMaskingPatternsMaskCannotHonour(t *testing.T) {
	for _, bad := range []string{`["("]`, `["x*"]`, `tok-1`, `[1]`} {
		setRequired(t)
		t.Setenv("WORKER_MASK_PATTERNS", bad)
		v := &pkgconfig.Validator{}
		config.Load(v)
		require.Len(t, v.Missing(), 1, bad)
		assert.Contains(t, v.Missing()[0], "WORKER_MASK_PATTERNS", bad)
	}
}

func TestLoad_ReadsTheValidationImageAndTheEngine(t *testing.T) {
	setRequired(t)
	t.Setenv("WAREHOUSE_ENGINE", "trino")
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.19.0@sha256:9d07", cfg.ValidationImage)
	assert.Equal(t, "trino", cfg.WarehouseEngine)
}

// The worker stops at startup without the image its checks run or the engine
// they check, and on an engine it does not know, rather than check the
// warehouse as another engine.
func TestLoad_RefusesNoValidationImageAndAnEngineItDoesNotKnow(t *testing.T) {
	setRequired(t)
	t.Setenv("VALIDATION_IMAGE", "")
	t.Setenv("WAREHOUSE_ENGINE", "")
	v := &pkgconfig.Validator{}
	config.Load(v)
	assert.Contains(t, v.Missing(), "VALIDATION_IMAGE")
	assert.Contains(t, v.Missing(), "WAREHOUSE_ENGINE")

	setRequired(t)
	t.Setenv("WAREHOUSE_ENGINE", "snowflake")
	v = &pkgconfig.Validator{}
	config.Load(v)
	assert.Equal(t, []string{`WAREHOUSE_ENGINE (invalid value "snowflake": expected one of postgres, trino, duckdb)`}, v.Missing())
}
