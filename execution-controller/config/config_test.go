package config

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_RetentionSweeperSettings(t *testing.T) {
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
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	os.Unsetenv("MAX_CONCURRENT_JOBS")
	defer func() { os.Unsetenv("VALIDATION_WAREHOUSE_SECRET") }()

	cfg := Load(&pkgconfig.Validator{})
	if cfg.MaxConcurrentJobs != 50 {
		t.Fatalf("want default 50, got %d", cfg.MaxConcurrentJobs)
	}
}

func TestLoad_MaxConcurrentJobsFromEnv(t *testing.T) {
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	os.Setenv("MAX_CONCURRENT_JOBS", "12")
	defer func() {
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
		"VALIDATION_WAREHOUSE_SECRET": "sec",
		"CONTINUO_DBT_IMAGE":          "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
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

func TestLoad_Defaults(t *testing.T) {
	for k, v := range map[string]string{
		"REDIS_HOST": "r", "REDIS_PORT": "6379", "REDIS_PASSWORD": "p",
		"POSTGRES_HOST": "h", "POSTGRES_DB": "d", "POSTGRES_USER": "u", "POSTGRES_PASSWORD": "pw",
		"S3_ENDPOINT_URL": "http://minio:9000", "S3_BUCKET": "b", "AWS_DEFAULT_REGION": "us-east-1",
		"VALIDATION_WAREHOUSE_SECRET": "sec", "DB_SSLMODE": "require",
		"CONTINUO_DBT_IMAGE": "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
	} {
		t.Setenv(k, v)
	}
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	require.Equal(t, 8084, cfg.HTTPPort)
	require.Equal(t, 50, cfg.MaxConcurrentJobs)
	require.Equal(t, 15*time.Minute, cfg.JobStartTimeout)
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
	assert.Equal(t, pkgconfig.MinJobStartTimeout, time.Duration(got.Minimum)*time.Minute)
	assert.Equal(t, pkgconfig.MaxJobStartTimeout, time.Duration(got.Maximum)*time.Minute)
}

// Every environment variable the compose service sets for
// execution-controller, which the e2e suite runs too, is one its code reads,
// by name, in execution-controller or pkg: a setting no code reads looks
// configurable while it changes nothing.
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
// no seed task on Postgres or DuckDB, where dbt's load keeps it. It refuses to
// start on an engine it has no answer for.
func TestLoad_SeedLoadMacroFollowsTheWarehouseEngine(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "sec")
	for engine, want := range map[string]bool{"": false, "postgres": false, "trino": true, "duckdb": false} {
		t.Setenv("WAREHOUSE_ENGINE", engine)
		v := &pkgconfig.Validator{}
		cfg := Load(v)
		assert.Equal(t, want, cfg.SeedLoadMacro, engine)
		assert.NotContains(t, strings.Join(v.Missing(), ","), "WAREHOUSE_ENGINE", engine)
	}

	t.Setenv("WAREHOUSE_ENGINE", "snowflake")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.False(t, cfg.SeedLoadMacro)
	assert.Contains(t, strings.Join(v.Missing(), ","), "WAREHOUSE_ENGINE (unsupported")
}

// The worker port, the folder of the worker PKI and the release version are
// read from the environment, with the port and the folder defaulted.
func TestLoad_WorkerPort(t *testing.T) {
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
