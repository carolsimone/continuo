package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"gopkg.in/yaml.v3"
)

// ComponentName names this component as the producer of the dead letters its
// stream consumers write and of the events whose envelope its outbox publisher
// renders.
const ComponentName = "agent-remediation"

// Config is the full agent-remediation runtime configuration, read once at boot.
type Config struct {
	Postgres pkgconfig.PostgresConfig
	Redis    pkgconfig.RedisConfig
	S3       pkgconfig.S3Config

	LLMProvider string // anthropic | openai | openai-compatible
	LLMAPIKey   string
	LLMModel    string
	LLMBaseURL  string // server root without /v1; empty: the provider's public address

	// LLMCacheTTL is how long a cached LLM propose result stays valid. The cache
	// only needs to survive the same-trigger redelivery window (a Redis PEL sweep
	// or outbox re-emit, seconds to minutes), so a short TTL both covers that and
	// bounds memory: the shared Redis runs noeviction and co-hosts the event
	// streams and OIDC sessions, so the cache must self-bound via its TTL rather
	// than rely on eviction. Defaults to 1h when unset; a non-positive value
	// falls back to that default so a misconfigured TTL can never disable
	// expiry, while a value that is not a Go duration at all fails start-up.
	LLMCacheTTL time.Duration

	GitHubToken   string // personal access token for GitHub API calls; empty = unauthenticated
	GitHubBaseURL string // GitHub REST API base URL; defaults to the public API

	// PRPollInterval is how often the PR-outcome reconciler polls GitHub for
	// fixes with an open PR. Non-positive values fall back to the default
	// so a misconfigured interval can never produce a hot loop; a value that is
	// not a Go duration at all fails start-up.
	PRPollInterval time.Duration

	// PROpeningGracePeriod bounds how long a fix can sit claimed for PR
	// creation (pr_state='opening') with no matching pull request on GitHub
	// before the reconciler's opening sweep releases it back to 'failed' for
	// retry. Non-positive values fall back to the default; a value that is not
	// a Go duration at all fails start-up.
	PROpeningGracePeriod time.Duration

	HTTPPort    string
	GRPCPort    string
	CatalogAddr string

	// FilesDir is AGENT_REMEDIATION_FILES_DIR: the folder of an
	// install's own flow, type and fixture files, which are loaded over the
	// built-in ones. A folder that does not exist means the install has none;
	// one that exists but cannot be read stops start-up.
	FilesDir string

	// ProjectRepoMapPath is the path to the project→repo YAML file. When empty
	// or missing, ProjectRepoPaths is an empty map and Step-2 source resolution
	// degrades gracefully for all projects.
	ProjectRepoMapPath string
	// ProjectRepoPaths maps a dbt project_name to its project root within the
	// source repo. Loaded from ProjectRepoMapPath at startup.
	ProjectRepoPaths map[string]string

	// SQLDialect is the sqlglot dialect name the ContractPackager adapter
	// passes to continuo-runtime's --dialect flag when packaging a proposed
	// python-node fix. Resolved from WAREHOUSE_ENGINE at startup (see
	// engineDialects) — the same shared-ConfigMap key topology-controller
	// reads for its own parser dialect, so both components agree on which
	// engines they can honour.
	SQLDialect string

	// ReleaseControllerURL is release-controller's HTTP root, used by the
	// ReleaseChecks adapter to submit the release checks of fixes and poll
	// their status.
	ReleaseControllerURL string

	// ReleaseCheckTimeout bounds how long a try awaits the verdict of its
	// release checks before the gate fails the try as timed out. It is measured
	// from when a check left the release queue and started running, so a backlog
	// never spends it; when no status can be read at all, it is measured from
	// when the gate submitted the checks instead.
	// Non-positive values fall back to the default so a misconfiguration can
	// never leave a fix waiting indefinitely; a value that is not a Go
	// duration at all fails start-up.
	ReleaseCheckTimeout time.Duration

	// ReleaseCheckPollInterval is how often the gate poller reads the release
	// checks of every remediation awaiting a verdict. Non-positive values fall
	// back to the default so a misconfigured interval can never produce a hot
	// loop; a value that is not a Go duration at all fails start-up.
	ReleaseCheckPollInterval time.Duration

	// RetentionDays and RetentionSweepIntervalMin pace the retention sweeper:
	// processed agent_remediation_outbox rows are deleted after RetentionDays,
	// message_processing dedup rows after the longer of RetentionDays and the
	// 30-day replay horizon, every RetentionSweepIntervalMin minutes. Both have
	// safe defaults.
	RetentionDays             int
	RetentionSweepIntervalMin int

	// MetricsPort is the port the Prometheus /metrics listener binds (METRICS_PORT).
	MetricsPort int

	// Maintenance is MAINTENANCE_ENABLED: while it is on, a try that comes due
	// is recorded skipped for every node instead of calling the model.
	Maintenance bool

	// ApproveBeforeCheck is AGENT_REMEDIATION_APPROVE_BEFORE_CHECK, the chart's
	// agentRemediation.approveBeforeCheck: while it is on, a try whose drafts
	// passed every check waits for a person to approve their release check
	// (Run the check or Reject) before the check runs. Unset or empty is off;
	// any value but "true" or "false" stops start-up.
	ApproveBeforeCheck bool
}

// approveBeforeCheckEnvKey names the environment variable of the install's
// check approval setting.
const approveBeforeCheckEnvKey = "AGENT_REMEDIATION_APPROVE_BEFORE_CHECK"

// projectReposFile is the on-disk structure of the project map at
// PROJECT_REPO_MAP_PATH: a top-level projects key mapping each project_name
// (dbt or python) to its project root within its repository.
type projectReposFile struct {
	Projects map[string]string `yaml:"projects"`
}

// defaultLLMCacheTTL bounds how long a cached LLM propose result lives. It only
// needs to cover the same-trigger redelivery window, and it also caps the memory
// the cache adds to the shared, noeviction Redis instance.
const defaultLLMCacheTTL = time.Hour

// defaultFilesDir is the folder the chart mounts an install's remediation
// files at.
const defaultFilesDir = "/etc/continuo-remediation-files"

// defaultPRPollInterval paces the PR-outcome reconciler; one minute keeps the
// fix table at most one poll behind GitHub without pressuring rate limits.
const defaultPRPollInterval = time.Minute

// defaultPROpeningGracePeriod bounds how long the opening sweep waits before
// releasing a stuck 'opening' claim with no matching GitHub PR. Ten minutes
// comfortably exceeds the seconds-scale S3-fetch-then-create-PR round trip a
// healthy claim completes in, so the sweep never races an in-flight creation.
const defaultPROpeningGracePeriod = 10 * time.Minute

// defaultReleaseControllerURL is release-controller's in-cluster service
// address, matching the same default ui already uses to reach it.
const defaultReleaseControllerURL = "http://release-controller:8088"

// defaultReleaseCheckTimeout bounds how long a release check is polled for
// a terminal verdict. It comfortably exceeds the compile, parse and validate
// stages a healthy check completes in, while still failing a try whose check
// wedges rather than polling forever.
const defaultReleaseCheckTimeout = 20 * time.Minute

// defaultReleaseCheckPollInterval paces the gate poller. Fifteen seconds keeps
// a verified fix at most one tick behind the check that proved it, at the cost of
// one cheap read per waiting remediation.
const defaultReleaseCheckPollInterval = 15 * time.Second

// engineDialects maps WAREHOUSE_ENGINE (the chart's validation.engine value,
// published to every component on the shared ConfigMap) to the sqlglot dialect
// name continuo-runtime renders SQL with. Mirrors topology-controller's
// _ENGINE_DIALECTS exactly: the two components must agree on which engines
// they can honour, so a release topology-controller accepts is never
// packaged here under a dialect topology-controller never validated it
// against.
var engineDialects = map[string]string{
	"postgres": "postgres",
	"trino":    "trino",
	"duckdb":   "duckdb",
}

// resolveSQLDialect reads WAREHOUSE_ENGINE and returns the sqlglot dialect
// name for it, defaulting an unset value to postgres (the engine an install
// that never chose one runs). Records a validation failure on v and returns
// "" for an engine with no dialect mapping, so a warehouse this component
// cannot honour fails startup rather than packaging under postgres's rules
// and having the wrong SQL reach a different warehouse.
func resolveSQLDialect(v *pkgconfig.Validator) string {
	engine := pkgconfig.EnvOrDefault("WAREHOUSE_ENGINE", "")
	if engine == "" {
		engine = "postgres"
	}
	dialect, ok := engineDialects[engine]
	if !ok {
		supported := make([]string, 0, len(engineDialects))
		for e := range engineDialects {
			supported = append(supported, e)
		}
		sort.Strings(supported)
		v.Add(fmt.Sprintf("WAREHOUSE_ENGINE (unsupported %q: expected one of %s)",
			engine, strings.Join(supported, ", ")))
		return ""
	}
	return dialect
}

// Load reads configuration from env vars, recording missing/invalid values on v
// so main can fail fast with a complete list.
//
// Every optional duration goes through v.DurationOrDefault rather than a silent
// fallback: an unset key runs the documented default, but a key set to
// something that is not a Go duration stops start-up naming that key. Those
// values are declared once in an install's chart values, and a typo there
// otherwise leaves a system that looks configured while the process runs the
// author's default.
func Load(v *pkgconfig.Validator) Config {
	llm := pkgconfig.LoadLLM(v)
	cfg := Config{
		Postgres:             pkgconfig.LoadPostgresWithDefaultDB(v, "continuo_agent_remediation"),
		Redis:                pkgconfig.LoadRedis(v),
		S3:                   pkgconfig.LoadS3(v),
		LLMProvider:          llm.Provider,
		LLMAPIKey:            v.OptionalSecretValue("LLM_API_KEY"),
		LLMModel:             v.Require("LLM_MODEL"),
		LLMBaseURL:           llm.BaseURL,
		LLMCacheTTL:          v.DurationOrDefault("LLM_CACHE_TTL", defaultLLMCacheTTL),
		GitHubToken:          v.OptionalSecretValue("GITHUB_TOKEN"),
		GitHubBaseURL:        pkgconfig.EnvOrDefault("GITHUB_BASE_URL", "https://api.github.com"),
		PRPollInterval:       v.DurationOrDefault("REMEDIATION_PR_POLL_INTERVAL", defaultPRPollInterval),
		PROpeningGracePeriod: v.DurationOrDefault("REMEDIATION_PR_OPENING_GRACE_PERIOD", defaultPROpeningGracePeriod),
		HTTPPort:             pkgconfig.EnvOrDefault("AGENT_REMEDIATION_HTTP_PORT", "8092"),
		GRPCPort:             pkgconfig.EnvOrDefault("AGENT_REMEDIATION_GRPC_PORT", "50054"),
		FilesDir:             pkgconfig.EnvOrDefault("AGENT_REMEDIATION_FILES_DIR", defaultFilesDir),
		CatalogAddr:          pkgconfig.EnvOrDefault("CONTINUO_CATALOG_ADDR", "catalog:50052"),
		ProjectRepoMapPath:   pkgconfig.EnvOrDefault("PROJECT_REPO_MAP_PATH", ""),
		ReleaseControllerURL: pkgconfig.EnvOrDefault("RELEASE_CONTROLLER_URL", defaultReleaseControllerURL),
		ReleaseCheckTimeout:  v.DurationOrDefault("RELEASE_CHECK_TIMEOUT", defaultReleaseCheckTimeout),
		ReleaseCheckPollInterval: v.DurationOrDefault(
			"RELEASE_CHECK_POLL_INTERVAL", defaultReleaseCheckPollInterval),

		RetentionDays:             pkgconfig.EnvIntOrDefault("RETENTION_DAYS", 7),
		RetentionSweepIntervalMin: pkgconfig.EnvIntOrDefault("RETENTION_SWEEP_INTERVAL_MINUTES", 60),

		MetricsPort: pkgconfig.LoadMetricsPort(v),

		Maintenance:        pkgconfig.LoadMaintenance(v),
		ApproveBeforeCheck: v.Switch(approveBeforeCheckEnvKey),
	}
	cfg.SQLDialect = resolveSQLDialect(v)
	// A non-positive TTL would either disable expiry (Redis treats a zero SET
	// expiration as "never expire") or make every write error; either defeats the
	// cache's memory self-bounding, so clamp it back to the default.
	if cfg.LLMCacheTTL <= 0 {
		cfg.LLMCacheTTL = defaultLLMCacheTTL
	}
	if cfg.PRPollInterval <= 0 {
		cfg.PRPollInterval = defaultPRPollInterval
	}
	if cfg.PROpeningGracePeriod <= 0 {
		cfg.PROpeningGracePeriod = defaultPROpeningGracePeriod
	}
	if cfg.ReleaseCheckTimeout <= 0 {
		cfg.ReleaseCheckTimeout = defaultReleaseCheckTimeout
	}
	if cfg.ReleaseCheckPollInterval <= 0 {
		cfg.ReleaseCheckPollInterval = defaultReleaseCheckPollInterval
	}
	cfg.ProjectRepoPaths = loadProjectRepos(cfg.ProjectRepoMapPath)
	return cfg
}

// loadProjectRepos reads the project→repo mapping from path. When path is
// empty or the file does not exist, it returns an empty map so the caller
// degrades gracefully. Parse errors are logged and also produce an empty map.
func loadProjectRepos(path string) map[string]string {
	if path == "" {
		slog.Info("PROJECT_REPO_MAP_PATH not set; project→repo mapping disabled")
		return map[string]string{}
	}
	// path is an operator-supplied deploy-time setting (PROJECT_REPO_MAP_PATH env
	// var), never derived from a request or other runtime input; Clean it before
	// reading purely to normalize traversal segments defensively.
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G304: trusted operator config path, not user input.
	if err != nil {
		if os.IsNotExist(err) {
			slog.Warn("project repo map file not found; project→repo mapping disabled", "path", path)
		} else {
			slog.Warn("failed to read project repo map; project→repo mapping disabled", "path", path, "error", err)
		}
		return map[string]string{}
	}
	var f projectReposFile
	if err := yaml.Unmarshal(data, &f); err != nil {
		slog.Warn("failed to parse project repo map; project→repo mapping disabled", "path", path, "error", err)
		return map[string]string{}
	}
	if f.Projects == nil {
		return map[string]string{}
	}
	return f.Projects
}
