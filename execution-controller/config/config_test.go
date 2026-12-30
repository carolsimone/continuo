package config

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

func TestLoad_RetentionSweeperSettings(t *testing.T) {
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
	os.Unsetenv("MAX_CONCURRENT_JOBS")

	cfg := Load(&pkgconfig.Validator{})
	if cfg.MaxConcurrentJobs != 50 {
		t.Fatalf("want default 50, got %d", cfg.MaxConcurrentJobs)
	}
}

func TestLoad_MaxConcurrentJobsFromEnv(t *testing.T) {
	os.Setenv("MAX_CONCURRENT_JOBS", "12")
	defer func() {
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
		"CONTINUO_DBT_IMAGE":    "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
		"OBJECT_ENCRYPTION_KEY": "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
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
		"DB_SSLMODE":            "require",
		"CONTINUO_DBT_IMAGE":    "ghcr.io/carolsimone/continuo-dbt:v1.2.3",
		"OBJECT_ENCRYPTION_KEY": "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
	} {
		t.Setenv(k, v)
	}
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	require.Equal(t, 8084, cfg.HTTPPort)
	require.Equal(t, 50, cfg.MaxConcurrentJobs)
	require.Equal(t, 60*time.Minute, cfg.JobMachineTimeout)
	require.Equal(t, 15*time.Minute, cfg.JobStartTimeout)
	require.Equal(t, 4096, cfg.ErrorMessageMaxLength)
	require.Equal(t, "b", cfg.S3.Bucket)
	require.Equal(t, "require", cfg.Postgres.SSLMode)
}

// Validation, seed-build, compile and table check Jobs run up to TASK_TIMEOUT_SECONDS; unset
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

// The machine timeout and the start timeout are whole seconds within their
// range; any other value stops the component at boot, and unset selects the
// chart's default.
func TestLoad_JobTimeouts(t *testing.T) {
	type timeoutCase struct {
		raw     string
		want    time.Duration
		invalid bool
	}
	for key, c := range map[string]struct {
		read  func(Config) time.Duration
		cases []timeoutCase
	}{
		"JOB_MACHINE_TIMEOUT_SECONDS": {func(c Config) time.Duration { return c.JobMachineTimeout }, []timeoutCase{
			{"", time.Hour, false}, {"60", time.Minute, false}, {"1800", 30 * time.Minute, false}, {"86400", 24 * time.Hour, false},
			{"59", 0, true}, {"0", 0, true}, {"86401", 0, true}, {"1h", 0, true}, {"18446744674", 0, true},
		}},
		"JOB_START_TIMEOUT_SECONDS": {func(c Config) time.Duration { return c.JobStartTimeout }, []timeoutCase{
			{"", 15 * time.Minute, false}, {"180", 3 * time.Minute, false}, {"60", time.Minute, false}, {"7200", 2 * time.Hour, false},
			{"59", 0, true}, {"7201", 0, true}, {"3m", 0, true},
			// 18446744674 s is 2^64 ns plus about ten minutes: refused, though its
			// nanoseconds would wrap into the range.
			{"18446744674", 0, true},
		}},
	} {
		for _, tc := range c.cases {
			t.Run(key+"="+tc.raw, func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(key, tc.raw)
				v := &pkgconfig.Validator{}
				cfg := Load(v)
				if tc.invalid {
					require.NotEmpty(t, v.Missing(), "a timeout the component cannot honour stops it at boot")
					assert.Contains(t, strings.Join(v.Missing(), ","), key)
					return
				}
				require.Empty(t, v.Missing())
				assert.Equal(t, tc.want, c.read(cfg))
			})
		}
	}
}

// The chart's execution.machineTimeoutMinutes and execution.startTimeoutMinutes
// allow the values the component accepts, in minutes, and default to its
// defaults: a value the chart allows but the component refused would render and
// then stop execution-controller at startup.
func TestJobTimeoutRangesMatchTheChart(t *testing.T) {
	chart := filepath.Join("..", "..", "deploy", "continuo")
	raw, err := os.ReadFile(filepath.Join(chart, "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties map[string]struct {
					Minimum int `json:"minimum"`
					Maximum int `json:"maximum"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	values, err := os.ReadFile(filepath.Join(chart, "values.yaml"))
	require.NoError(t, err)

	for key, want := range map[string]struct{ lo, hi, def time.Duration }{
		"machineTimeoutMinutes": {pkgconfig.MinJobMachineTimeout, pkgconfig.MaxJobMachineTimeout, pkgconfig.DefaultJobMachineTimeout},
		"startTimeoutMinutes":   {pkgconfig.MinJobStartTimeout, pkgconfig.MaxJobStartTimeout, pkgconfig.DefaultJobStartTimeout},
	} {
		got, ok := schema.Properties.Execution.Properties[key]
		require.True(t, ok, "the chart's schema has execution.%s", key)
		assert.Equal(t, want.lo, time.Duration(got.Minimum)*time.Minute, key)
		assert.Equal(t, want.hi, time.Duration(got.Maximum)*time.Minute, key)

		def := regexp.MustCompile(`(?m)^  ` + key + `: (\d+)$`).FindSubmatch(values)
		require.NotNil(t, def, "values.yaml sets execution.%s", key)
		assert.Equal(t, strconv.Itoa(int(want.def.Minutes())), string(def[1]), key)
	}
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

// execution-controller names no Secret in a recipe: the worker maps each
// project's roles to Secrets, so it starts with no warehouse Secret and no Job
// storage Secret, whatever storage keys it holds itself.
func TestLoad_NeedsNoWarehouseOrJobStorageSecret(t *testing.T) {
	setRequiredEnv(t)
	for _, k := range []string{"VALIDATION_WAREHOUSE_SECRET", "JOB_S3_SECRET_NAME", "AWS_ACCESS_KEY_ID_FILE", "AWS_SECRET_ACCESS_KEY_FILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "k")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "s")
	v := &pkgconfig.Validator{}
	Load(v)
	assert.Empty(t, v.Missing())
}

// execution-controller marks every seed task for the seed load macro
// on a Trino warehouse, where dbt-trino's own load drops the seed's table, and
// no seed task on Postgres or DuckDB, where dbt's load keeps it. It refuses to
// start on an engine it has no answer for.
func TestLoad_SeedLoadMacroFollowsTheWarehouseEngine(t *testing.T) {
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

// A release check's seed build loads its seed with the empty seed load of the
// install's engine, postgres when WAREHOUSE_ENGINE is unset.
func TestLoad_TheWarehouseEngineNamesTheSeedBuildsEmptySeedLoad(t *testing.T) {
	for engine, want := range map[string]string{"": "postgres", "postgres": "postgres", "trino": "trino", "duckdb": "duckdb"} {
		t.Setenv("WAREHOUSE_ENGINE", engine)
		cfg := Load(&pkgconfig.Validator{})
		assert.Equal(t, want, cfg.WarehouseEngine, engine)
	}
}

// TENANT_JOB_SHARES names each tenant's Job share as a JSON object of tenant
// to a whole number of at least 1; a value execution-controller cannot honour
// stops it at boot, naming the key.
func TestLoad_TenantJobShares(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		want    map[string]int
		invalid bool
	}{
		{"unset", "", map[string]int{}, false},
		{"empty", "{}", map[string]int{}, false},
		{"two tenants", `{"acme":3,"globex":20}`, map[string]int{"acme": 3, "globex": 20}, false},
		{"a share of 0", `{"acme":0}`, nil, true},
		{"a negative share", `{"acme":-2}`, nil, true},
		{"a share that is no whole number", `{"acme":2.5}`, nil, true},
		{"a share that is no number", `{"acme":"3"}`, nil, true},
		{"an empty tenant", `{"":3}`, nil, true},
		{"no JSON object", `acme=3`, nil, true},
		{"a list", `[3]`, nil, true},
		{"a closing brace too many", `{"acme":2}}`, nil, true},
		{"a closing bracket after the object", `{"acme":2}]`, nil, true},
		{"two objects", `{"acme":2} {"globex":3}`, nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("TENANT_JOB_SHARES", c.raw)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if c.invalid {
				assert.Contains(t, strings.Join(v.Missing(), ","), "TENANT_JOB_SHARES")
				return
			}
			require.Empty(t, v.Missing())
			assert.Equal(t, c.want, cfg.TenantJobShares)
		})
	}
}

// The chart refuses a share below the one execution-controller accepts.
func TestTenantJobSharesMinimumMatchesTheChart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					TenantJobShares struct {
						AdditionalProperties struct {
							Type    string `json:"type"`
							Minimum int    `json:"minimum"`
						} `json:"additionalProperties"`
					} `json:"tenantJobShares"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	got := schema.Properties.Execution.Properties.TenantJobShares.AdditionalProperties
	assert.Equal(t, "integer", got.Type)
	assert.Equal(t, minTenantJobShare, got.Minimum)
}

// TENANT_FILE_STREAMS, TENANT_FILE_BYTES_PER_SECOND and
// TENANT_OUTPUT_BYTES_PER_SECOND are every tenant's quota on the worker port,
// and TENANT_QUOTAS a tenant's own, each field it leaves out taken from them;
// a value execution-controller cannot honour stops it at boot, naming the key.
func TestLoad_TenantQuotas(t *testing.T) {
	def := model.TenantQuota{FileStreams: 16, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 64 << 20}
	cases := []struct {
		name    string
		env     map[string]string
		want    map[string]model.TenantQuota
		invalid string
	}{
		{name: "unset", want: map[string]model.TenantQuota{"acme": def}},
		{name: "defaults set", env: map[string]string{"TENANT_FILE_STREAMS": "4", "TENANT_FILE_BYTES_PER_SECOND": "2097152",
			"TENANT_OUTPUT_BYTES_PER_SECOND": "32768"},
			want: map[string]model.TenantQuota{"acme": {FileStreams: 4, FileBytesPerSecond: 2 << 20, OutputBytesPerSecond: 32 << 10}}},
		{name: "a tenant's own", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"fileStreams":2},"globex":{"fileBytesPerSecond":1048576,"outputBytesPerSecond":16384}}`},
			want: map[string]model.TenantQuota{
				"acme":    {FileStreams: 2, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 64 << 20},
				"globex":  {FileStreams: 16, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 16 << 10},
				"initech": def,
			}},
		{name: "the minimums and the maximum", env: map[string]string{"TENANT_FILE_STREAMS": "1", "TENANT_FILE_BYTES_PER_SECOND": "1048576",
			"TENANT_OUTPUT_BYTES_PER_SECOND": "2147483647", "TENANT_QUOTAS": `{"acme":{"fileStreams":2147483647,"outputBytesPerSecond":16384}}`},
			want: map[string]model.TenantQuota{
				"acme":   {FileStreams: 2147483647, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 16 << 10},
				"globex": {FileStreams: 1, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 2147483647},
			}},
		{name: "no streams", env: map[string]string{"TENANT_FILE_STREAMS": "0"}, invalid: "TENANT_FILE_STREAMS"},
		{name: "above the maximum", env: map[string]string{"TENANT_FILE_BYTES_PER_SECOND": "2147483648"}, invalid: "TENANT_FILE_BYTES_PER_SECOND"},
		{name: "a tenant's own above the maximum", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"outputBytesPerSecond":2147483648}}`}, invalid: "TENANT_QUOTAS"},
		{name: "a tenant's own no whole number", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"fileStreams":1.5}}`}, invalid: "TENANT_QUOTAS"},
		{name: "less than a file chunk a second", env: map[string]string{"TENANT_FILE_BYTES_PER_SECOND": "1048575"}, invalid: "TENANT_FILE_BYTES_PER_SECOND"},
		{name: "less than an output chunk a second", env: map[string]string{"TENANT_OUTPUT_BYTES_PER_SECOND": "16383"}, invalid: "TENANT_OUTPUT_BYTES_PER_SECOND"},
		{name: "no number", env: map[string]string{"TENANT_FILE_STREAMS": "many"}, invalid: "TENANT_FILE_STREAMS"},
		{name: "a tenant's own below the minimum", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"fileStreams":0}}`}, invalid: "TENANT_QUOTAS"},
		{name: "a field it does not know", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"streams":2}}`}, invalid: "TENANT_QUOTAS"},
		{name: "two tenants refused, the first by name named", env: map[string]string{"TENANT_QUOTAS": `{"zeta":{"fileStreams":0},"acme":{"fileStreams":0}}`},
			invalid: `fileStreams of tenant "acme"`},
		{name: "a tenant's own null", env: map[string]string{"TENANT_QUOTAS": `{"acme":null}`}, invalid: "TENANT_QUOTAS"},
		{name: "a field null", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"fileStreams":null}}`}, invalid: "TENANT_QUOTAS"},
		{name: "an empty tenant", env: map[string]string{"TENANT_QUOTAS": `{"":{"fileStreams":2}}`}, invalid: "TENANT_QUOTAS"},
		{name: "no JSON object", env: map[string]string{"TENANT_QUOTAS": `acme=2`}, invalid: "TENANT_QUOTAS"},
		{name: "a closing brace too many", env: map[string]string{"TENANT_QUOTAS": `{"acme":{"fileStreams":2}}}`}, invalid: "TENANT_QUOTAS"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setRequiredEnv(t)
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			if c.invalid != "" {
				assert.Contains(t, strings.Join(v.Missing(), ","), c.invalid)
				return
			}
			require.Empty(t, v.Missing())
			for tenant, want := range c.want {
				assert.Equal(t, want, cfg.TenantQuotas.Of(tenant), tenant)
			}
		})
	}
}

// The chart's defaults, minimums and maximum of the quotas, in its values,
// its schema and its own helper, are the ones execution-controller has and
// accepts.
func TestTenantQuotasMatchTheChart(t *testing.T) {
	// field is a quota field's schema; the tenants field's
	// additionalProperties holds each tenant's own fields.
	type field struct {
		Minimum              int `json:"minimum"`
		Maximum              int `json:"maximum"`
		AdditionalProperties struct {
			Properties map[string]struct {
				Minimum int `json:"minimum"`
				Maximum int `json:"maximum"`
			} `json:"properties"`
		} `json:"additionalProperties"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.schema.json"))
	require.NoError(t, err)
	var schema struct {
		Properties struct {
			Execution struct {
				Properties struct {
					TenantQuotas struct {
						Properties map[string]field `json:"properties"`
					} `json:"tenantQuotas"`
				} `json:"properties"`
			} `json:"execution"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &schema))
	quotas := schema.Properties.Execution.Properties.TenantQuotas.Properties
	own := quotas["tenants"].AdditionalProperties.Properties
	helpers, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "templates", "_helpers.tpl"))
	require.NoError(t, err)
	values, err := os.ReadFile(filepath.Join("..", "..", "deploy", "continuo", "values.yaml"))
	require.NoError(t, err)

	fields := []struct {
		key      string
		min, def int
	}{
		{"fileStreams", minTenantFileStreams, defaultTenantFileStreams},
		{"fileBytesPerSecond", minTenantFileBytesPerSecond, defaultTenantFileBytesPerSecond},
		{"outputBytesPerSecond", minTenantOutputBytesPerSecond, defaultTenantOutputBytesPerSecond},
	}
	for _, f := range fields {
		for where, got := range map[string][2]int{
			"execution.tenantQuotas." + f.key:             {quotas[f.key].Minimum, quotas[f.key].Maximum},
			"execution.tenantQuotas.tenants.<t>." + f.key: {own[f.key].Minimum, own[f.key].Maximum},
		} {
			assert.Equal(t, [2]int{f.min, maxQuota}, got, "values.schema.json's %s takes what execution-controller takes", where)
		}
		assert.Contains(t, string(values), fmt.Sprintf("    %s: %d\n", f.key, f.def), "values.yaml's execution.tenantQuotas.%s is execution-controller's default", f.key)
	}
	assert.Contains(t, string(helpers), fmt.Sprintf(`$out := dict "fileStreams" %d "fileBytesPerSecond" %d "outputBytesPerSecond" %d`,
		defaultTenantFileStreams, defaultTenantFileBytesPerSecond, defaultTenantOutputBytesPerSecond), "_helpers.tpl's quota defaults are execution-controller's")
	assert.Contains(t, string(helpers), fmt.Sprintf(`$mins := dict "fileStreams" %d "fileBytesPerSecond" %d "outputBytesPerSecond" %d`,
		minTenantFileStreams, minTenantFileBytesPerSecond, minTenantOutputBytesPerSecond), "_helpers.tpl's quota minimums are execution-controller's")
	assert.Contains(t, string(helpers), fmt.Sprintf("$max := %d", maxQuota), "_helpers.tpl's quota maximum is execution-controller's")
}

// The tenants' sealed files are read and written with keys derived from the
// install key, so the component refuses to start without it, or with a value
// that is no such key, rather than store a tenant's file plain.
func TestLoad_RequiresTheInstallKey(t *testing.T) {
	for _, value := range []string{"", "AQEB"} {
		setRequiredEnv(t)
		t.Setenv("OBJECT_ENCRYPTION_KEY", value)
		t.Setenv("OBJECT_ENCRYPTION_KEY_FILE", "")
		v := &pkgconfig.Validator{}
		Load(v)
		assert.Len(t, v.Missing(), 1, "value %q", value)
		assert.Contains(t, strings.Join(v.Missing(), ","), "OBJECT_ENCRYPTION_KEY", "value %q", value)
	}
}
