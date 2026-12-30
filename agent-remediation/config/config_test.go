package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setBaseEnv populates all required env vars so Validator reports no missing entries.
func setBaseEnv(t *testing.T) {
	t.Helper()
	// The optional Postgres keys whose environment value would change what
	// Load returns are cleared; a test that needs one sets it.
	for _, key := range []string{"POSTGRES_PORT", "DB_MAX_OPEN_CONNS", "DB_MAX_IDLE_CONNS"} {
		t.Setenv(key, "")
	}
	t.Setenv("POSTGRES_HOST", "localhost")
	t.Setenv("POSTGRES_USER", "u")
	t.Setenv("POSTGRES_PASSWORD", "p")
	t.Setenv("REDIS_HOST", "localhost")
	t.Setenv("REDIS_PORT", "6379")
	t.Setenv("REDIS_PASSWORD", "r")
	t.Setenv("S3_ENDPOINT_URL", "http://localhost:9000")
	t.Setenv("S3_BUCKET", "b")
	t.Setenv("OBJECT_ENCRYPTION_KEY", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("LLM_PROVIDER", "anthropic")
	t.Setenv("LLM_MODEL", "claude-sonnet-4-6")
	t.Setenv("MAINTENANCE_ENABLED", "false")
}

func TestLoad_DefaultsAndRequired(t *testing.T) {
	setBaseEnv(t)
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "8092", cfg.HTTPPort)
	assert.Equal(t, "catalog:50052", cfg.CatalogAddr)
	assert.Equal(t, time.Hour, cfg.LLMCacheTTL, "LLM_CACHE_TTL must default to 1h so no new required env var is introduced")
}

// TestLoad_LLMCacheTTLOverride verifies LLM_CACHE_TTL overrides the default.
func TestLoad_LLMCacheTTLOverride(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("LLM_CACHE_TTL", "1h30m")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 90*time.Minute, cfg.LLMCacheTTL)
}

// TestLoad_LLMCacheTTLNonPositiveFallsBackToDefault verifies that a zero or
// negative TTL is clamped back to the default. A zero SET expiration would make
// entries permanent, and a negative one would make every write error; either
// defeats the cache's memory self-bounding on the shared noeviction Redis.
func TestLoad_LLMCacheTTLNonPositiveFallsBackToDefault(t *testing.T) {
	for _, val := range []string{"0s", "-1s"} {
		t.Run(val, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv("LLM_CACHE_TTL", val)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, time.Hour, cfg.LLMCacheTTL)
		})
	}
}

// TestLoad_GitHubDefaults verifies that when neither GITHUB_TOKEN nor
// GITHUB_BASE_URL is set, Load returns the documented defaults.
func TestLoad_GitHubDefaults(t *testing.T) {
	setBaseEnv(t)
	// Ensure neither variable is inherited from the test environment.
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_BASE_URL", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "", cfg.GitHubToken, "GitHubToken must default to empty string")
	assert.Equal(t, "https://api.github.com", cfg.GitHubBaseURL, "GitHubBaseURL must default to the public GitHub API")
}

// TestLoad_GitHubTokenRead verifies that GITHUB_TOKEN is read from the environment.
func TestLoad_GitHubTokenRead(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("GITHUB_TOKEN", "ghp_test123")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "ghp_test123", cfg.GitHubToken)
}

// TestLoad_GitHubBaseURLRead verifies that GITHUB_BASE_URL overrides the default.
func TestLoad_GitHubBaseURLRead(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("GITHUB_BASE_URL", "https://github.example.com/api/v3")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "https://github.example.com/api/v3", cfg.GitHubBaseURL)
}

// TestLoad_ProjectRepoMapPath_Empty verifies that when PROJECT_REPO_MAP_PATH
// is unset, ProjectRepoPaths is an empty (non-nil) map and no error is raised.
func TestLoad_ProjectRepoMapPath_Empty(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("PROJECT_REPO_MAP_PATH", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.NotNil(t, cfg.ProjectRepoPaths)
	assert.Empty(t, cfg.ProjectRepoPaths)
}

// TestLoad_ProjectRepoMapPath_LoadsYAML verifies that when PROJECT_REPO_MAP_PATH
// points to a valid YAML file, ProjectRepoPaths is populated correctly.
func TestLoad_ProjectRepoMapPath_LoadsYAML(t *testing.T) {
	setBaseEnv(t)

	tmp := t.TempDir()
	yamlPath := tmp + "/project_repos.yaml"
	content := `projects:
  svc-a: services/svc-a
  svc-b: services/svc-b
`
	require.NoError(t, os.WriteFile(yamlPath, []byte(content), 0o600))
	t.Setenv("PROJECT_REPO_MAP_PATH", yamlPath)

	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "services/svc-a", cfg.ProjectRepoPaths["svc-a"])
	assert.Equal(t, "services/svc-b", cfg.ProjectRepoPaths["svc-b"])
}

// TestLoad_ProjectRepoMapPath_MissingFile verifies that a non-existent file
// produces an empty map without causing a startup failure.
func TestLoad_ProjectRepoMapPath_MissingFile(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("PROJECT_REPO_MAP_PATH", "/nonexistent/path/project_repos.yaml")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.NotNil(t, cfg.ProjectRepoPaths)
	assert.Empty(t, cfg.ProjectRepoPaths)
}

// TestLoad_SQLDialectDefaultsToPostgres verifies that an install which never
// set WAREHOUSE_ENGINE (the same ConfigMap key topology-controller reads for
// its own parser dialect) keeps packaging against postgres.
func TestLoad_SQLDialectDefaultsToPostgres(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("WAREHOUSE_ENGINE", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "postgres", cfg.SQLDialect)
}

// TestLoad_SQLDialectMapsSupportedEngines verifies that each supported engine
// resolves to the continuo-runtime --dialect value of its own name.
func TestLoad_SQLDialectMapsSupportedEngines(t *testing.T) {
	for _, tc := range []struct{ engine, dialect string }{
		{"postgres", "postgres"},
		{"trino", "trino"},
		{"duckdb", "duckdb"},
	} {
		t.Run(tc.engine, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv("WAREHOUSE_ENGINE", tc.engine)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, tc.dialect, cfg.SQLDialect)
		})
	}
}

// TestLoad_SQLDialectRejectsUnsupportedEngine verifies that an engine with no
// dialect mapping fails startup instead of silently packaging under the
// wrong dialect. Falling back to postgres would render SQL a non-postgres
// warehouse rejects, and further from the cause than a boot-time failure.
func TestLoad_SQLDialectRejectsUnsupportedEngine(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("WAREHOUSE_ENGINE", "snowflake")
	v := &pkgconfig.Validator{}
	Load(v)
	missing := v.Missing()
	require.NotEmpty(t, missing, "an unsupported WAREHOUSE_ENGINE must fail startup")
	assert.Contains(t, strings.Join(missing, " "), "snowflake")
}

// TestLoad_ReleaseChecksDefaults verifies that an install which never
// set RELEASE_CONTROLLER_URL or RELEASE_CHECK_TIMEOUT gets the documented
// defaults: the release-controller's in-cluster service address, and a cap on
// how long a release check is polled for of 20 minutes plus the hour a Job may
// wait for a machine.
func TestLoad_ReleaseChecksDefaults(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RELEASE_CONTROLLER_URL", "")
	t.Setenv("RELEASE_CHECK_TIMEOUT", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "http://release-controller:8088", cfg.ReleaseControllerURL)
	assert.Equal(t, 80*time.Minute, cfg.ReleaseCheckTimeout)
}

// TestLoad_ReleaseChecksOverrides verifies both env vars override
// their defaults.
func TestLoad_ReleaseChecksOverrides(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RELEASE_CONTROLLER_URL", "http://release-controller.other:9000")
	t.Setenv("RELEASE_CHECK_TIMEOUT", "5m")
	t.Setenv("JOB_MACHINE_TIMEOUT_SECONDS", "60")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "http://release-controller.other:9000", cfg.ReleaseControllerURL)
	assert.Equal(t, 6*time.Minute, cfg.ReleaseCheckTimeout)
}

// TestLoad_AReleaseCheckMayWaitForAMachine verifies that a release check gets
// the install's machine timeout on top of RELEASE_CHECK_TIMEOUT, so a fix is
// not given up while a Job of its check may still get a machine, and that a
// machine timeout execution-controller refuses stops this component too.
func TestLoad_AReleaseCheckMayWaitForAMachine(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("JOB_MACHINE_TIMEOUT_SECONDS", "7200")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 140*time.Minute, cfg.ReleaseCheckTimeout)

	t.Setenv("JOB_MACHINE_TIMEOUT_SECONDS", "2h")
	v = &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, strings.Join(v.Missing(), " "), "JOB_MACHINE_TIMEOUT_SECONDS")
}

// TestLoad_ReleaseCheckTimeoutNonPositiveFallsBackToDefault verifies a zero
// or negative timeout is clamped back to the default rather than producing a
// poll loop with no cap (0) or one that never runs (negative).
func TestLoad_ReleaseCheckTimeoutNonPositiveFallsBackToDefault(t *testing.T) {
	for _, val := range []string{"0s", "-1s"} {
		t.Run(val, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv("RELEASE_CHECK_TIMEOUT", val)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, 80*time.Minute, cfg.ReleaseCheckTimeout)
		})
	}
}

// TestLoad_ReleaseCheckPollIntervalDefault verifies an install that never set
// RELEASE_CHECK_POLL_INTERVAL gets the documented 15 second cadence for the
// loop that reads each waiting try's release checks.
func TestLoad_ReleaseCheckPollIntervalDefault(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RELEASE_CHECK_POLL_INTERVAL", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 15*time.Second, cfg.ReleaseCheckPollInterval)
}

// TestLoad_ReleaseCheckPollIntervalOverride verifies the env var overrides
// the default cadence.
func TestLoad_ReleaseCheckPollIntervalOverride(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RELEASE_CHECK_POLL_INTERVAL", "5s")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 5*time.Second, cfg.ReleaseCheckPollInterval)
}

// TestLoad_ReleaseCheckPollIntervalNonPositiveFallsBackToDefault verifies a
// zero or negative interval is clamped back to the default rather than
// producing a hot loop (0 panics a ticker) or one that never runs.
func TestLoad_ReleaseCheckPollIntervalNonPositiveFallsBackToDefault(t *testing.T) {
	for _, val := range []string{"0s", "-1s"} {
		t.Run(val, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv("RELEASE_CHECK_POLL_INTERVAL", val)
			v := &pkgconfig.Validator{}
			cfg := Load(v)
			require.Empty(t, v.Missing())
			assert.Equal(t, 15*time.Second, cfg.ReleaseCheckPollInterval)
		})
	}
}

// TestLoad_MalformedDurationFailsStartup pins the fail-closed rule for every
// duration an operator can override.
//
// Each of these keys reaches the component from the chart's values, and a value
// the component cannot read is an operator who asked for one behaviour and would
// have got a different one with nothing anywhere saying so: the install looks
// configured, the key greps cleanly in values.yaml, and the process runs the
// author's default. Start-up fails naming the key instead.
func TestLoad_MalformedDurationFailsStartup(t *testing.T) {
	for _, key := range []string{
		"LLM_CACHE_TTL",
		"REMEDIATION_PR_POLL_INTERVAL",
		"REMEDIATION_PR_OPENING_GRACE_PERIOD",
		"RELEASE_CHECK_TIMEOUT",
		"RELEASE_CHECK_POLL_INTERVAL",
	} {
		t.Run(key, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv(key, "20 minutes") // not a Go duration
			v := &pkgconfig.Validator{}
			Load(v)

			missing := v.Missing()
			require.Len(t, missing, 1, "a value the component cannot honour must stop start-up")
			assert.Contains(t, missing[0], key,
				"the boot log must name the key the operator has to correct")
		})
	}
}

// TestLoad_UnsetDurationIsNotAMisconfiguration is the control: every one of
// those keys stays optional. An install that never set them boots on the
// documented defaults.
func TestLoad_UnsetDurationIsNotAMisconfiguration(t *testing.T) {
	setBaseEnv(t)
	v := &pkgconfig.Validator{}
	cfg := Load(v)

	require.Empty(t, v.Missing())
	assert.Equal(t, time.Hour, cfg.LLMCacheTTL)
	assert.Equal(t, time.Minute, cfg.PRPollInterval)
	assert.Equal(t, 10*time.Minute, cfg.PROpeningGracePeriod)
	assert.Equal(t, 80*time.Minute, cfg.ReleaseCheckTimeout)
	assert.Equal(t, 15*time.Second, cfg.ReleaseCheckPollInterval)
}

func TestLoad_HonoursSSLModeAndPool(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("POSTGRES_DB", "continuo_x")
	t.Setenv("DB_SSLMODE", "require")
	t.Setenv("DB_MAX_OPEN_CONNS", "9")

	v := &pkgconfig.Validator{}
	cfg := Load(v)

	require.Empty(t, v.Missing())
	dsn, err := cfg.Postgres.DSN()
	require.NoError(t, err)
	assert.Contains(t, dsn, "sslmode='require'")
	assert.Equal(t, 9, cfg.Postgres.Pool.MaxOpenConns)
}

func TestLoad_DefaultsTheDatabaseName(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("POSTGRES_DB", "")

	v := &pkgconfig.Validator{}
	cfg := Load(v)

	require.Empty(t, v.Missing())
	assert.Equal(t, "continuo_agent_remediation", cfg.Postgres.DB)
}

func TestLoad_RetentionSweeperDefaults(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RETENTION_DAYS", "")
	t.Setenv("RETENTION_SWEEP_INTERVAL_MINUTES", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 7, cfg.RetentionDays)
	assert.Equal(t, 60, cfg.RetentionSweepIntervalMin)
}

func TestLoad_RetentionSweeperOverrides(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("RETENTION_DAYS", "45")
	t.Setenv("RETENTION_SWEEP_INTERVAL_MINUTES", "15")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, 45, cfg.RetentionDays)
	assert.Equal(t, 15, cfg.RetentionSweepIntervalMin)
}

func TestLoad_ReadsMaintenance(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("MAINTENANCE_ENABLED", "true")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.True(t, cfg.Maintenance)
	assert.Empty(t, v.Missing())
}

func TestLoad_RequiresMaintenance(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("MAINTENANCE_ENABLED", "yes")
	v := &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, strings.Join(v.Missing(), ","), "MAINTENANCE_ENABLED")
}

func TestLoad_CheckApprovalIsOffByDefault(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AGENT_REMEDIATION_APPROVE_BEFORE_CHECK", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.False(t, cfg.ApproveBeforeCheck)
	assert.Empty(t, v.Missing())
}

func TestLoad_ReadsCheckApproval(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AGENT_REMEDIATION_APPROVE_BEFORE_CHECK", "true")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.True(t, cfg.ApproveBeforeCheck)
	assert.Empty(t, v.Missing())
}

// A value the component cannot read stops it, rather than running the
// fixes' release checks with no person's approval the operator asked for.
func TestLoad_RefusesACheckApprovalItCannotRead(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AGENT_REMEDIATION_APPROVE_BEFORE_CHECK", "on")
	v := &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, strings.Join(v.Missing(), ","), `AGENT_REMEDIATION_APPROVE_BEFORE_CHECK (invalid value "on"`)
}

func TestLoad_BaseURLForEveryProvider(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("LLM_PROVIDER", "anthropic")
	t.Setenv("LLM_BASE_URL", "https://llm-gateway.corp.example/")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, "https://llm-gateway.corp.example", cfg.LLMBaseURL)
}

func TestLoad_RejectsBaseURLEmptyAfterTrim(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("LLM_PROVIDER", "anthropic")
	t.Setenv("LLM_BASE_URL", "/")
	v := &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, v.Missing(), "LLM_BASE_URL (must be an http:// or https:// server root with no user:password@, ?query or #fragment, without a trailing /v1)")
}

func TestLoad_RejectsBaseURLEndingInV1(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("LLM_PROVIDER", "openai-compatible")
	t.Setenv("LLM_BASE_URL", "https://api.mistral.ai/v1")
	v := &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, v.Missing(), "LLM_BASE_URL (must be an http:// or https:// server root with no user:password@, ?query or #fragment, without a trailing /v1)")
}

func TestLLMKeyFromFile(t *testing.T) {
	setBaseEnv(t)
	keyFile := filepath.Join(t.TempDir(), "LLM_API_KEY")
	require.NoError(t, os.WriteFile(keyFile, []byte("key-from-file\n"), 0o600))
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("LLM_API_KEY_FILE", keyFile)

	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "key-from-file", cfg.LLMAPIKey)
}

func TestGitHubTokenFromFile(t *testing.T) {
	setBaseEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "GITHUB_TOKEN")
	require.NoError(t, os.WriteFile(tokenFile, []byte("ghp_fromfile\n"), 0o600))
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_TOKEN_FILE", tokenFile)

	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "ghp_fromfile", cfg.GitHubToken)
}

func TestGitHubTokenGivenTwiceIsRefused(t *testing.T) {
	setBaseEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "GITHUB_TOKEN")
	require.NoError(t, os.WriteFile(tokenFile, []byte("ghp_fromfile"), 0o600))
	t.Setenv("GITHUB_TOKEN", "ghp_fromenv")
	t.Setenv("GITHUB_TOKEN_FILE", tokenFile)

	v := &pkgconfig.Validator{}
	Load(v)
	assert.Contains(t, v.Missing(), "GITHUB_TOKEN: set GITHUB_TOKEN or GITHUB_TOKEN_FILE, not both")
}

// loadWith loads the configuration with the named variables set on top of the
// base environment, and returns the loaded Config and what the validator
// reports.
func loadWith(t *testing.T, env map[string]string) (Config, []string) {
	t.Helper()
	setBaseEnv(t)
	for k, val := range env {
		t.Setenv(k, val)
	}
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	return cfg, v.Missing()
}

// TestLoad_IgnoresTheRemovedMaxAttemptsSetting verifies that a leftover
// AGENT_REMEDIATION_MAX_ATTEMPTS in an install's environment changes nothing
// the component loads and does not stop start-up: the tries a remediation
// makes come from its flow's tries.
func TestLoad_IgnoresTheRemovedMaxAttemptsSetting(t *testing.T) {
	without, missingWithout := loadWith(t, map[string]string{"AGENT_REMEDIATION_MAX_ATTEMPTS": ""})
	require.Empty(t, missingWithout)
	for _, val := range []string{"7", "not-a-number"} {
		t.Run(val, func(t *testing.T) {
			with, missing := loadWith(t, map[string]string{"AGENT_REMEDIATION_MAX_ATTEMPTS": val})
			require.Empty(t, missing)
			assert.Equal(t, without, with)
		})
	}
}

// TestLoad_IgnoresAgentRemediationEngine verifies that an
// AGENT_REMEDIATION_ENGINE in an install's environment, whatever its value,
// changes nothing the component loads and does not stop start-up: the component
// reads no such setting.
func TestLoad_IgnoresAgentRemediationEngine(t *testing.T) {
	without, missingWithout := loadWith(t, map[string]string{"AGENT_REMEDIATION_ENGINE": ""})
	require.Empty(t, missingWithout)
	for _, val := range []string{"legacy", "runner", "x"} {
		t.Run(val, func(t *testing.T) {
			with, missing := loadWith(t, map[string]string{"AGENT_REMEDIATION_ENGINE": val})
			require.Empty(t, missing)
			assert.Equal(t, without, with)
		})
	}
}

// TestLoad_FilesDirDefault verifies that an install that never set
// AGENT_REMEDIATION_FILES_DIR looks for its remediation files in the
// folder the chart mounts them at.
func TestLoad_FilesDirDefault(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AGENT_REMEDIATION_FILES_DIR", "")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "/etc/continuo-remediation-files", cfg.FilesDir)
}

// TestLoad_FilesDirOverride verifies the variable names another folder.
func TestLoad_FilesDirOverride(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("AGENT_REMEDIATION_FILES_DIR", "/srv/remediation-files")
	v := &pkgconfig.Validator{}
	cfg := Load(v)
	require.Empty(t, v.Missing())
	assert.Equal(t, "/srv/remediation-files", cfg.FilesDir)
}

// The tenants' sealed files are read and written with keys derived from the
// install key, so the component refuses to start without it, or with a value
// that is no such key, rather than store a tenant's file plain.
func TestLoad_RequiresTheInstallKey(t *testing.T) {
	for _, value := range []string{"", "AQEB"} {
		setBaseEnv(t)
		t.Setenv("OBJECT_ENCRYPTION_KEY", value)
		t.Setenv("OBJECT_ENCRYPTION_KEY_FILE", "")
		v := &pkgconfig.Validator{}
		Load(v)
		assert.Len(t, v.Missing(), 1, "value %q", value)
		assert.Contains(t, strings.Join(v.Missing(), ","), "OBJECT_ENCRYPTION_KEY", "value %q", value)
	}
}
