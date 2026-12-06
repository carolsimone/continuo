package config

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestLoad_RetentionSweeperSettings(t *testing.T) {
	t.Setenv("K8S_NAMESPACE", "ns")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	t.Setenv("RETENTION_DAYS", "")
	t.Setenv("RETENTION_SWEEP_INTERVAL_MINUTES", "")
	cfg := Load(&pkgconfig.Validator{})
	require.Equal(t, 7, cfg.RetentionDays)
	require.Equal(t, 60, cfg.RetentionSweepIntervalMin)
	t.Setenv("RETENTION_DAYS", "45")
	t.Setenv("RETENTION_SWEEP_INTERVAL_MINUTES", "15")
	cfg = Load(&pkgconfig.Validator{})
	require.Equal(t, 45, cfg.RetentionDays)
	require.Equal(t, 15, cfg.RetentionSweepIntervalMin)
}

func TestLoad_MaxConcurrentJobsDefault(t *testing.T) {
	os.Setenv("K8S_NAMESPACE", "default")
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	os.Unsetenv("MAX_CONCURRENT_JOBS")
	defer func() { os.Unsetenv("K8S_NAMESPACE"); os.Unsetenv("VALIDATION_WAREHOUSE_SECRET") }()

	cfg := Load(&pkgconfig.Validator{})
	if cfg.MaxConcurrentJobs != 50 {
		t.Fatalf("want default 50, got %d", cfg.MaxConcurrentJobs)
	}
}

func TestLoad_MaxConcurrentJobsFromEnv(t *testing.T) {
	os.Setenv("K8S_NAMESPACE", "default")
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	os.Setenv("MAX_CONCURRENT_JOBS", "12")
	defer func() {
		os.Unsetenv("K8S_NAMESPACE")
		os.Unsetenv("VALIDATION_WAREHOUSE_SECRET")
		os.Unsetenv("MAX_CONCURRENT_JOBS")
	}()

	cfg := Load(&pkgconfig.Validator{})
	if cfg.MaxConcurrentJobs != 12 {
		t.Fatalf("want 12, got %d", cfg.MaxConcurrentJobs)
	}
}

// setRequiredEnv sets every variable Load requires, so a test sees only the
// validation failures it provokes.
func setRequiredEnv(t *testing.T) {
	t.Helper()
	for k, v := range map[string]string{
		"REDIS_HOST": "r", "REDIS_PORT": "6379", "REDIS_PASSWORD": "p",
		"POSTGRES_HOST": "h", "POSTGRES_DB": "d", "POSTGRES_USER": "u", "POSTGRES_PASSWORD": "pw",
		"S3_ENDPOINT_URL": "http://minio:9000", "S3_BUCKET": "b", "AWS_DEFAULT_REGION": "us-east-1",
		"K8S_NAMESPACE": "ns", "VALIDATION_WAREHOUSE_SECRET": "sec",
		"CONTINUO_DBT_IMAGE":  "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
		"JOB_SERVICE_ACCOUNT": "continuo-job",
	} {
		t.Setenv(k, v)
	}
}

// A dbt Job's setup step copies continuo-dbt from CONTINUO_DBT_IMAGE, and no
// image of continuo's own can be assumed, so execution-controller refuses to
// start without it rather than create Jobs whose pods cannot start.
func TestLoad_RequiresTheContinuoDbtImage(t *testing.T) {
	setRequiredEnv(t)
	v := &pkgconfig.Validator{}
	Load(v)
	require.Empty(t, v.Missing())

	t.Setenv("CONTINUO_DBT_IMAGE", "")
	v = &pkgconfig.Validator{}
	Load(v)
	assert.Equal(t, []string{"CONTINUO_DBT_IMAGE"}, v.Missing())
}

// Every Job pod runs under the Job ServiceAccount JOB_SERVICE_ACCOUNT names,
// the one with no permissions whose token no pod mounts. Kubernetes gives a
// pod that names no ServiceAccount the namespace's default one, so
// execution-controller refuses to start without the name rather than create
// pods under an account it cannot vouch for.
func TestLoad_RequiresTheJobServiceAccount(t *testing.T) {
	setRequiredEnv(t)
	v := &pkgconfig.Validator{}
	Load(v)
	require.Empty(t, v.Missing())

	t.Setenv("JOB_SERVICE_ACCOUNT", "")
	v = &pkgconfig.Validator{}
	Load(v)
	assert.Equal(t, []string{"JOB_SERVICE_ACCOUNT"}, v.Missing())
}

func TestLoad_MaxConcurrentJobs(t *testing.T) {
	cases := []struct {
		raw     string
		want    int
		invalid bool
	}{
		{"", 50, false},
		{"7", 7, false},
		{"0", 0, true},
		{"-3", 0, true},
		{"fifty", 0, true},
	}
	for _, c := range cases {
		t.Run(c.raw, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("MAX_CONCURRENT_JOBS", c.raw)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if c.invalid {
				require.NotEmpty(t, v.Missing(), "a cap the component cannot honour stops it at boot")
				assert.Contains(t, strings.Join(v.Missing(), ","), "MAX_CONCURRENT_JOBS")
				return
			}
			require.Empty(t, v.Missing())
			assert.Equal(t, c.want, cfg.MaxConcurrentJobs)
		})
	}
}

func TestLoad_UnionOfDispatchAndObserveSettings(t *testing.T) {
	for k, v := range map[string]string{
		"REDIS_HOST": "r", "REDIS_PORT": "6379", "REDIS_PASSWORD": "p",
		"POSTGRES_HOST": "h", "POSTGRES_DB": "d", "POSTGRES_USER": "u", "POSTGRES_PASSWORD": "pw",
		"S3_ENDPOINT_URL": "http://minio:9000", "S3_BUCKET": "b", "AWS_DEFAULT_REGION": "us-east-1",
		"K8S_NAMESPACE": "ns", "VALIDATION_WAREHOUSE_SECRET": "sec", "DB_SSLMODE": "require",
		"CONTINUO_DBT_IMAGE":  "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
		"JOB_SERVICE_ACCOUNT": "continuo-job",
	} {
		t.Setenv(k, v)
	}
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	require.Equal(t, 8084, cfg.HTTPPort)
	require.Equal(t, 50, cfg.MaxConcurrentJobs)
	require.Equal(t, 15*time.Minute, cfg.JobStartTimeout)
	require.Equal(t, 30*time.Minute, cfg.JobTTL)
	require.Equal(t, 50, cfg.LogTailLines)
	require.Equal(t, 4096, cfg.ErrorMessageMaxLength)
	require.Equal(t, "b", cfg.S3.Bucket)
	require.Equal(t, "require", cfg.Postgres.SSLMode)
}

// Validation, seed-build and compile Jobs run up to TASK_TIMEOUT_SECONDS; unset
// selects the chart's default.
func TestLoad_TaskTimeout(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("TASK_TIMEOUT_SECONDS", "")
	v := &pkgconfig.Validator{}
	require.Equal(t, 24*time.Hour, Load(v).TaskTimeout)
	t.Setenv("TASK_TIMEOUT_SECONDS", "7200")
	require.Equal(t, 2*time.Hour, Load(v).TaskTimeout)
	t.Setenv("TASK_TIMEOUT_SECONDS", "60")
	Load(v)
	assert.Contains(t, strings.Join(v.Missing(), " "), "TASK_TIMEOUT_SECONDS")
}

func TestLoad_JobStartTimeout(t *testing.T) {
	cases := []struct {
		raw     string
		want    time.Duration
		invalid bool
	}{
		{"", 15 * time.Minute, false},
		{"180", 3 * time.Minute, false},
		{"60", time.Minute, false},
		{"7200", 2 * time.Hour, false},
		{"59", 0, true},
		{"7201", 0, true},
		{"3m", 0, true},
		// 18446744674 s is 2^64 ns plus about ten minutes: refused, though its
		// nanoseconds would wrap into the range.
		{"18446744674", 0, true},
	}
	for _, c := range cases {
		t.Run(c.raw, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("JOB_START_TIMEOUT_SECONDS", c.raw)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if c.invalid {
				require.NotEmpty(t, v.Missing(), "a start timeout the component cannot honour stops it at boot")
				assert.Contains(t, strings.Join(v.Missing(), ","), "JOB_START_TIMEOUT_SECONDS")
				return
			}
			require.Empty(t, v.Missing())
			assert.Equal(t, c.want, cfg.JobStartTimeout)
		})
	}
}

// The chart's execution.startTimeoutMinutes is the value the component accepts,
// in minutes: a value the chart allows but the component refused would render
// and then stop execution-controller at startup.
func TestJobStartTimeoutRangeMatchesTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					StartTimeoutMinutes struct {
						Minimum int `json:"minimum"`
						Maximum int `json:"maximum"`
					} `json:"startTimeoutMinutes"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	got := schema.Properties.Execution.Properties.StartTimeoutMinutes
	assert.Equal(t, MinJobStartTimeout, time.Duration(got.Minimum)*time.Minute)
	assert.Equal(t, MaxJobStartTimeout, time.Duration(got.Maximum)*time.Minute)
}

func TestLoad_JobTTL(t *testing.T) {
	cases := []struct {
		raw     string
		want    time.Duration
		invalid bool
	}{
		{"", 30 * time.Minute, false},
		{"1800", 30 * time.Minute, false},
		{"2700", 45 * time.Minute, false},
		{"60", time.Minute, false},
		{"604800", 7 * 24 * time.Hour, false},
		{"59", 0, true},
		{"0", 0, true},
		{"-60", 0, true},
		{"604801", 0, true},
		{"30m", 0, true},
		{"1800.5", 0, true},
		// 18446744674 s is 2^64 ns plus about ten minutes: refused, though its
		// nanoseconds would wrap into the range.
		{"18446744674", 0, true},
	}
	for _, c := range cases {
		t.Run(c.raw, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("JOB_TTL_SECONDS", c.raw)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if c.invalid {
				require.NotEmpty(t, v.Missing(), "a finished-Job TTL the component cannot honour stops it at boot")
				assert.Contains(t, strings.Join(v.Missing(), ","), "JOB_TTL_SECONDS")
				return
			}
			require.Empty(t, v.Missing())
			assert.Equal(t, c.want, cfg.JobTTL)
		})
	}
}

// The chart's execution.jobTTLMinutes accepts the range the component accepts
// and defaults to the component's default, in its schema, its values and the
// helper that renders JOB_TTL_SECONDS (whose default a release without the key
// gets): a value the chart allows but the component refused would render and
// then stop execution-controller at startup, and an install without the key
// would get another TTL than one that never set it.
func TestJobTTLRangeAndDefaultMatchTheChart(t *testing.T) {
	rawSchema, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					JobTTLMinutes struct {
						Type    string `json:"type"`
						Minimum int    `json:"minimum"`
						Maximum int    `json:"maximum"`
					} `json:"jobTTLMinutes"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(rawSchema, &schema))
	bounds := schema.Properties.Execution.Properties.JobTTLMinutes
	assert.Equal(t, "integer", bounds.Type, "values.schema.json execution.jobTTLMinutes takes whole minutes")
	assert.Equal(t, MinJobTTL, time.Duration(bounds.Minimum)*time.Minute, "values.schema.json minimum")
	assert.Equal(t, MaxJobTTL, time.Duration(bounds.Maximum)*time.Minute, "values.schema.json maximum")

	rawValues, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.yaml"))
	require.NoError(t, err)
	var values struct {
		Execution struct {
			JobTTLMinutes int `yaml:"jobTTLMinutes"`
		} `yaml:"execution"`
	}
	require.NoError(t, yaml.Unmarshal(rawValues, &values))
	assert.Equal(t, defaultJobTTL, time.Duration(values.Execution.JobTTLMinutes)*time.Minute, "values.yaml default")

	rawHelpers, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "templates", "_helpers.tpl"))
	require.NoError(t, err)
	helper := regexp.MustCompile(`(?s)define "continuo\.execution\.jobTTLSeconds".*?\$m := (\d+) -}}.*?\(lt \$m (\d+)\) \(gt \$m (\d+)\)`).
		FindStringSubmatch(string(rawHelpers))
	require.NotNil(t, helper, "_helpers.tpl defines continuo.execution.jobTTLSeconds with a default and a range check")
	minutes := func(s string) time.Duration {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)
		return time.Duration(n) * time.Minute
	}
	assert.Equal(t, defaultJobTTL, minutes(helper[1]), "_helpers.tpl default")
	assert.Equal(t, MinJobTTL, minutes(helper[2]), "_helpers.tpl minimum")
	assert.Equal(t, MaxJobTTL, minutes(helper[3]), "_helpers.tpl maximum")
}

func TestKubeClientRateLimit(t *testing.T) {
	cases := []struct {
		name        string
		qps, burst  string
		wantQPS     int
		wantBurst   int
		wantInvalid []string
	}{
		{name: "unset selects the defaults", wantQPS: 50, wantBurst: 100},
		{name: "both set", qps: "20", burst: "40", wantQPS: 20, wantBurst: 40},
		{name: "lowest values", qps: "1", burst: "1", wantQPS: 1, wantBurst: 1},
		{name: "highest values", qps: "1000", burst: "2000", wantQPS: 1000, wantBurst: 2000},
		{name: "burst equal to qps", qps: "30", burst: "30", wantQPS: 30, wantBurst: 30},
		{name: "qps zero", qps: "0", burst: "100", wantInvalid: []string{"K8S_CLIENT_QPS"}},
		{name: "qps above the range", qps: "1001", burst: "2000", wantInvalid: []string{"K8S_CLIENT_QPS"}},
		{name: "qps not a whole number", qps: "2.5", burst: "100", wantInvalid: []string{"K8S_CLIENT_QPS"}},
		{name: "qps not a number", qps: "fast", burst: "100", wantInvalid: []string{"K8S_CLIENT_QPS"}},
		{name: "burst zero", qps: "10", burst: "0", wantInvalid: []string{"K8S_CLIENT_BURST"}},
		{name: "burst above the range", qps: "10", burst: "2001", wantInvalid: []string{"K8S_CLIENT_BURST"}},
		{name: "burst below qps", qps: "50", burst: "49", wantInvalid: []string{"K8S_CLIENT_BURST"}},
		// An explicit qps above the default burst needs an explicit burst.
		{name: "qps above the default burst", qps: "200", wantInvalid: []string{"K8S_CLIENT_BURST"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("K8S_CLIENT_QPS", c.qps)
			t.Setenv("K8S_CLIENT_BURST", c.burst)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if len(c.wantInvalid) > 0 {
				require.NotEmpty(t, v.Missing(), "a rate limit the component cannot honour stops it at boot")
				for _, key := range c.wantInvalid {
					assert.Contains(t, strings.Join(v.Missing(), ","), key)
				}
				return
			}
			require.Empty(t, v.Missing())
			assert.Equal(t, c.wantQPS, cfg.K8sClientQPS)
			assert.Equal(t, c.wantBurst, cfg.K8sClientBurst)
		})
	}
}

// The chart's execution.kubeClientQPS and execution.kubeClientBurst accept
// the ranges the component accepts: a value the chart allows but the component
// refused would render and then stop execution-controller at startup.
func TestKubeClientRateLimitRangesMatchTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	type bounds struct {
		Minimum int `json:"minimum"`
		Maximum int `json:"maximum"`
	}
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					KubeClientQPS   bounds `json:"kubeClientQPS"`
					KubeClientBurst bounds `json:"kubeClientBurst"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	qps := schema.Properties.Execution.Properties.KubeClientQPS
	burst := schema.Properties.Execution.Properties.KubeClientBurst
	assert.Equal(t, MinK8sClientQPS, qps.Minimum)
	assert.Equal(t, MaxK8sClientQPS, qps.Maximum)
	assert.Equal(t, MinK8sClientBurst, burst.Minimum)
	assert.Equal(t, MaxK8sClientBurst, burst.Maximum)
}

// Every environment variable the compose service and the e2e manifest set for
// execution-controller is one its code reads, by name, in execution-controller
// or pkg: a setting no code reads looks configurable while it changes
// nothing.
func TestDeploymentsSetOnlySettingsTheServiceReads(t *testing.T) {
	root := filepath.Join("..", "..")
	read := func(rel ...string) string {
		raw, err := os.ReadFile(filepath.Join(append([]string{root}, rel...)...)) //nolint:gosec // G304: fixed repository paths
		require.NoError(t, err)
		return string(raw)
	}
	block := regexp.MustCompile(`(?ms)^  execution-controller:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(read("docker-compose.yml"))
	require.NotNil(t, block, "docker-compose.yml has an execution-controller service")
	set := map[string][]string{}
	for _, m := range regexp.MustCompile(`(?m)^\s+- ([A-Z][A-Z0-9_]*)=`).FindAllStringSubmatch(block[1], -1) {
		set[m[1]] = append(set[m[1]], "docker-compose.yml")
	}
	manifest := filepath.Join("tests", "e2e", "k8s", "execution-controller-deployment.yaml")
	for _, m := range regexp.MustCompile(`(?m)^\s+- name: ([A-Z][A-Z0-9_]*)\s*$`).FindAllStringSubmatch(read(manifest), -1) {
		set[m[1]] = append(set[m[1]], manifest)
	}
	require.NotEmpty(t, set)

	var code strings.Builder
	for _, dir := range []string{filepath.Join(root, "execution-controller"), filepath.Join(root, "pkg")} {
		require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			raw, err := os.ReadFile(path) //nolint:gosec // G304: a Go file under the repository
			code.Write(raw)
			return err
		}))
	}
	src := code.String()
	for key, where := range set {
		assert.True(t, strings.Contains(src, `"`+key+`"`), "%s, set by %v, is read by no code", key, where)
	}
}

// A Job pod gets the S3 key by reference to a Secret, so execution-controller
// refuses to start with S3 keys of its own and no Job Secret to hand its pods.
func TestJobS3SecretRequiredWithStaticKeys(t *testing.T) {
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(keyFile, []byte("file-key\n"), 0o600))

	// The Job Secret's name is a variable so the linter does not read the
	// JOB_S3_SECRET_NAME entry below as a credential.
	jobS3Name := "continuo-job-s3"
	cases := map[string]struct {
		env     map[string]string
		missing bool
	}{
		"keys in the environment": {env: map[string]string{
			"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s",
		}, missing: true},
		"access key in a file": {env: map[string]string{
			"AWS_ACCESS_KEY_ID_FILE": keyFile, "AWS_SECRET_ACCESS_KEY_FILE": keyFile,
		}, missing: true},
		"only the secret key": {env: map[string]string{
			"AWS_SECRET_ACCESS_KEY": "s",
		}, missing: true},
		"keys and a Job Secret": {env: map[string]string{
			"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "JOB_S3_SECRET_NAME": jobS3Name,
		}},
		"no keys, the SDK's default chain": {env: map[string]string{}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv("K8S_NAMESPACE", "ns")
			t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
			for _, k := range []string{
				"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID_FILE",
				"AWS_SECRET_ACCESS_KEY_FILE", "JOB_S3_SECRET_NAME",
			} {
				t.Setenv(k, "")
			}
			for k, val := range tc.env {
				t.Setenv(k, val)
			}
			v := &pkgconfig.Validator{}
			Load(v)
			if tc.missing {
				assert.Contains(t, v.Missing(), "JOB_S3_SECRET_NAME")
			} else {
				assert.NotContains(t, v.Missing(), "JOB_S3_SECRET_NAME")
			}
		})
	}
}

// execution-controller marks every seed task for the seed load macro
// on a Trino warehouse, where dbt-trino's own load drops the seed's table, and
// no seed task on Postgres, where dbt's load keeps it. It refuses to start
// on an engine it has no answer for.
func TestLoad_SeedLoadMacroFollowsTheWarehouseEngine(t *testing.T) {
	t.Setenv("K8S_NAMESPACE", "ns")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	for engine, want := range map[string]bool{"": false, "postgres": false, "trino": true} {
		t.Setenv("WAREHOUSE_ENGINE", engine)
		v := &pkgconfig.Validator{}
		cfg := Load(v)
		assert.Equal(t, want, cfg.SeedLoadMacro, engine)
		assert.NotContains(t, strings.Join(v.Missing(), ","), "WAREHOUSE_ENGINE", engine)
	}

	t.Setenv("WAREHOUSE_ENGINE", "duckdb")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.False(t, cfg.SeedLoadMacro)
	assert.Contains(t, strings.Join(v.Missing(), ","), "WAREHOUSE_ENGINE (unsupported")
}

// Every engine continuo supports states whether its seed tasks get the seed
// load macro, so adding an engine to pkg/warehouse fails here until it does.
func TestEverySupportedEngineStatesItsSeedLoad(t *testing.T) {
	stated := make([]string, 0, len(seedLoadMacroEngines))
	for engine := range seedLoadMacroEngines {
		stated = append(stated, engine)
	}
	assert.ElementsMatch(t, warehouse.Engines(), stated)
}

// The worker port, the folder of the worker PKI and the release version are
// read from the environment, with the port and the folder defaulted.
func TestLoad_WorkerPort(t *testing.T) {
	t.Setenv("K8S_NAMESPACE", "ns")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	t.Setenv("CONTINUO_DBT_IMAGE", "img")
	t.Setenv("WORKER_GRPC_PORT", "")
	t.Setenv("WORKER_PKI_DIR", "")
	t.Setenv("CONTINUO_VERSION", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.NotContains(t, strings.Join(v.Missing(), " "), "WORKER_GRPC_PORT")
	assert.Equal(t, 50057, cfg.WorkerGRPCPort)
	assert.Equal(t, "/etc/continuo/worker-pki", cfg.WorkerPKIDir)
	assert.Empty(t, cfg.Version)

	t.Setenv("WORKER_GRPC_PORT", "6000")
	t.Setenv("WORKER_PKI_DIR", "/pki")
	t.Setenv("CONTINUO_VERSION", "0.27.0")
	cfg = Load(v)
	assert.Equal(t, 6000, cfg.WorkerGRPCPort)
	assert.Equal(t, "/pki", cfg.WorkerPKIDir)
	assert.Equal(t, "0.27.0", cfg.Version)

	for _, bad := range []string{"0", "70000", "port"} {
		t.Setenv("WORKER_GRPC_PORT", bad)
		v := &pkgconfig.Validator{}
		Load(v)
		assert.Contains(t, strings.Join(v.Missing(), " "), "WORKER_GRPC_PORT", bad)
	}
}

// A CONTINUO_VERSION that is no X.Y.Z release stops the component, since the
// worker check would otherwise read it as a build that is no release and
// accept a worker of any version.
func TestLoad_ContinuoVersionMustBeARelease(t *testing.T) {
	t.Setenv("K8S_NAMESPACE", "ns")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	t.Setenv("CONTINUO_DBT_IMAGE", "img")
	for _, good := range []string{"", "0.27.0", "v0.27.0", "0.0.0-dev", "0.27.0+abc"} {
		t.Setenv("CONTINUO_VERSION", good)
		v := &pkgconfig.Validator{}
		Load(v)
		assert.NotContains(t, strings.Join(v.Missing(), " "), "CONTINUO_VERSION", good)
	}
	for _, bad := range []string{"dev", "0.27", "latest", "0.27.x"} {
		t.Setenv("CONTINUO_VERSION", bad)
		v := &pkgconfig.Validator{}
		Load(v)
		assert.Contains(t, strings.Join(v.Missing(), " "), "CONTINUO_VERSION", bad)
	}
}

// The internal port, which the ui reads, is read from INTERNAL_GRPC_PORT,
// 50058 when unset; a value that is no port stops the component.
func TestLoad_InternalPort(t *testing.T) {
	t.Setenv("K8S_NAMESPACE", "ns")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	t.Setenv("CONTINUO_DBT_IMAGE", "img")
	t.Setenv("INTERNAL_GRPC_PORT", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.NotContains(t, strings.Join(v.Missing(), " "), "INTERNAL_GRPC_PORT")
	assert.Equal(t, 50058, cfg.InternalGRPCPort)

	t.Setenv("INTERNAL_GRPC_PORT", "6001")
	assert.Equal(t, 6001, Load(v).InternalGRPCPort)

	for _, bad := range []string{"0", "70000", "port"} {
		t.Setenv("INTERNAL_GRPC_PORT", bad)
		v := &pkgconfig.Validator{}
		Load(v)
		assert.Contains(t, strings.Join(v.Missing(), " "), "INTERNAL_GRPC_PORT", bad)
	}
}
