package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// ComponentName names this component as the producer of the dead letters its
// stream consumers write.
const ComponentName = "execution-controller"

// defaultShutdownGrace bounds the graceful-shutdown sequence: the in-flight
// drain plus the infra-close handlers. Override with SHUTDOWN_GRACE (e.g. "30s").
const defaultShutdownGrace = 15 * time.Second

// defaultMaxConcurrentJobs is the admission cap when MAX_CONCURRENT_JOBS is unset.
const defaultMaxConcurrentJobs = 50

// The start timeout's default and the range execution-controller accepts:
// the chart's execution.startTimeoutMinutes, 1 to 120 minutes.
const (
	defaultJobStartTimeout = 15 * time.Minute
	MinJobStartTimeout     = time.Minute
	MaxJobStartTimeout     = 2 * time.Hour
)

// The finished-Job TTL's default and the range execution-controller accepts:
// the chart's execution.jobTTLMinutes, 1 minute to 7 days.
const (
	defaultJobTTL = 30 * time.Minute
	MinJobTTL     = time.Minute
	MaxJobTTL     = 7 * 24 * time.Hour
)

// The Kubernetes client's request rate limit: its defaults and the ranges
// execution-controller accepts, the chart's execution.kubeClientQPS and
// execution.kubeClientBurst.
const (
	defaultK8sClientQPS   = 50
	defaultK8sClientBurst = 100
	MinK8sClientQPS       = 1
	MaxK8sClientQPS       = 1000
	MinK8sClientBurst     = 1
	MaxK8sClientBurst     = 2000
)

// The worker port, the internal port and the folder of the worker PKI when
// WORKER_GRPC_PORT, INTERNAL_GRPC_PORT and WORKER_PKI_DIR are unset.
const (
	defaultWorkerGRPCPort   = 50057
	defaultInternalGRPCPort = 50058
	defaultWorkerPKIDir     = "/etc/continuo/worker-pki"
)

// Config holds every setting the component reads at boot.
type Config struct {
	Redis    pkgconfig.RedisConfig
	Postgres pkgconfig.PostgresConfig
	// S3 is where terminal Jobs' logs and structured results are uploaded.
	S3 pkgconfig.S3Config

	// Retention sweeper: processed execution_outbox rows are deleted after
	// RetentionDays, message_processing dedup rows after the longer of
	// RetentionDays and the 30-day replay horizon. Both have safe defaults.
	RetentionDays             int
	RetentionSweepIntervalMin int

	HTTPPort int

	// K8sNamespace is where every Job is created and observed.
	K8sNamespace string
	// MaxConcurrentJobs is the Job capacity: it caps the deployments holding it
	// (reserved, starting, running or terminating) across every replica.
	MaxConcurrentJobs int
	// JobStartTimeout is how long a Job's pod may take, after the Job is
	// created, to start any container; past it the attempt is ended.
	JobStartTimeout time.Duration
	// JobTTL is how long a finished task, validation, seed-build or compile
	// Job, and its pod, stays on the cluster before Kubernetes deletes it.
	JobTTL time.Duration
	// K8sClientQPS and K8sClientBurst limit the requests per second the
	// Kubernetes client sends, and how many it may send at once in a spike.
	K8sClientQPS   int
	K8sClientBurst int
	// LogTailLines is how many trailing log lines feed the error message.
	LogTailLines int
	// ErrorMessageMaxLength truncates the error message recorded for a failed Job.
	ErrorMessageMaxLength int

	// ShutdownGrace bounds the graceful-shutdown drain + infra teardown.
	ShutdownGrace time.Duration

	// TaskTimeout is TASK_TIMEOUT_SECONDS: how long the container of every
	// validation, seed-build and compile Job may run. A task's own timeout
	// arrives on its dispatch.
	TaskTimeout time.Duration

	// MetricsPort is the port the Prometheus /metrics listener binds (METRICS_PORT).
	MetricsPort int

	// WorkerGRPCPort is the worker port (WORKER_GRPC_PORT), where workers
	// register and hold their connections.
	WorkerGRPCPort int
	// InternalGRPCPort is the internal port (INTERNAL_GRPC_PORT), where the
	// ui reads the workers' connections. No worker reaches it.
	InternalGRPCPort int
	// WorkerPKIDir is the folder (WORKER_PKI_DIR) holding the worker
	// certificate authority (ca.crt, ca.key), execution-controller's own
	// certificate for the worker port (tls.crt, tls.key) and the standing
	// registration token (token). The chart mounts its worker PKI Secret there.
	WorkerPKIDir string
	// Version is the continuo release this build belongs to (CONTINUO_VERSION,
	// the chart's appVersion), empty for a build that is no release. A worker
	// is taken only when it runs this release's minor version or the one
	// before it; an empty Version checks only the protocol.
	Version string

	// SeedLoadMacro is true when the pod of every task that loads a seed gets
	// the seed load macro (see seedLoadMacroEngines), as WAREHOUSE_ENGINE, the
	// install's warehouse engine (postgres when unset), states. An engine
	// continuo does not support is recorded on the validator, so
	// execution-controller refuses to start.
	SeedLoadMacro bool
}

// seedLoadMacroEngines states, for every supported warehouse engine, whether
// a seed task's pod gets the seed load macro: continuo's seed materialization
// for Trino, which loads the seed without dropping its table. On Trino it
// does, since dbt-trino's own load (trino__reset_csv_table) drops the table
// and creates it again on every load. On Postgres it does not: dbt's own load
// (default__reset_csv_table) keeps the table, truncating it and inserting the
// rows, and drops it only on a full refresh.
var seedLoadMacroEngines = map[string]bool{
	"postgres": false,
	"trino":    true,
}

// Load reads configuration from environment variables. v accumulates missing
// required vars; check v.Missing() after calling.
func Load(v *pkgconfig.Validator) Config {
	// Every Job this component creates attaches the warehouse Secret named by
	// VALIDATION_WAREHOUSE_SECRET via envFrom. The k8s adapter reads it through
	// os.Getenv; it is required here so a missing name fails at boot rather
	// than failing every Job at dispatch time.
	_ = v.Require("VALIDATION_WAREHOUSE_SECRET")
	// The setup step of every dbt Job whose team container runs continuo-dbt
	// copies the program from the image CONTINUO_DBT_IMAGE names (the chart
	// sets it on the shared ConfigMap). The k8s adapter reads it through
	// os.Getenv; no default image can be assumed, so a missing one fails at
	// boot rather than creating Jobs whose pods cannot start.
	_ = v.Require("CONTINUO_DBT_IMAGE")
	// Every Job pod runs under the ServiceAccount JOB_SERVICE_ACCOUNT names
	// (the chart, compose and the e2e manifests create it with no permissions,
	// and no Job pod mounts its token). The k8s adapter reads it through
	// os.Getenv; a pod that names none would run as the namespace's default
	// account, so a missing name fails at boot.
	_ = v.Require("JOB_SERVICE_ACCOUNT")

	requireJobS3SecretWithStaticKeys(v)

	k8sClientQPS, k8sClientBurst := k8sClientRateLimit(v)
	engine, _ := pkgconfig.LoadWarehouse(v)

	return Config{
		Redis:    pkgconfig.LoadRedis(v),
		Postgres: pkgconfig.LoadPostgres(v),
		S3:       pkgconfig.LoadS3(v),

		RetentionDays:             envInt("RETENTION_DAYS", 7),
		RetentionSweepIntervalMin: envInt("RETENTION_SWEEP_INTERVAL_MINUTES", 60),

		HTTPPort:              envInt("HTTP_PORT", 8084),
		K8sNamespace:          v.Require("K8S_NAMESPACE"),
		MaxConcurrentJobs:     maxConcurrentJobs(v),
		JobStartTimeout:       wholeSecondsInRange(v, "JOB_START_TIMEOUT_SECONDS", defaultJobStartTimeout, MinJobStartTimeout, MaxJobStartTimeout),
		JobTTL:                wholeSecondsInRange(v, "JOB_TTL_SECONDS", defaultJobTTL, MinJobTTL, MaxJobTTL),
		K8sClientQPS:          k8sClientQPS,
		K8sClientBurst:        k8sClientBurst,
		LogTailLines:          envInt("LOG_TAIL_LINES", 50),
		ErrorMessageMaxLength: envInt("ERROR_MESSAGE_MAX_LENGTH", 4096),

		ShutdownGrace: pkgconfig.EnvDurationOrDefault("SHUTDOWN_GRACE", defaultShutdownGrace),

		TaskTimeout: pkgconfig.LoadTaskTimeout(v),

		MetricsPort: pkgconfig.LoadMetricsPort(v),

		WorkerGRPCPort:   wholeNumberInRange(v, "WORKER_GRPC_PORT", defaultWorkerGRPCPort, 1, 65535),
		InternalGRPCPort: wholeNumberInRange(v, "INTERNAL_GRPC_PORT", defaultInternalGRPCPort, 1, 65535),
		WorkerPKIDir:     pkgconfig.EnvOrDefault("WORKER_PKI_DIR", defaultWorkerPKIDir),
		Version:          releaseVersion(v),

		SeedLoadMacro: seedLoadMacroEngines[engine],
	}
}

// requireJobS3SecretWithStaticKeys requires JOB_S3_SECRET_NAME when
// execution-controller holds S3 keys of its own, as values or files. Job pods
// get the keys by reference to that Secret and never as values, so without it
// they would run with no key while this process has one. The adapter reads the
// name and the Secret's key names through os.Getenv. The keys are read on a
// throwaway validator: S3 loading reports any problem with them.
func requireJobS3SecretWithStaticKeys(v *pkgconfig.Validator) {
	var probe pkgconfig.Validator
	if probe.OptionalSecret("AWS_ACCESS_KEY_ID").IsSet() || probe.OptionalSecret("AWS_SECRET_ACCESS_KEY").IsSet() {
		_ = v.Require("JOB_S3_SECRET_NAME")
	}
}

// maxConcurrentJobs reads the Job capacity: the most deployments holding it
// at once, across every replica. A value that is not a whole
// number of at least 1 is a validation failure.
func maxConcurrentJobs(v *pkgconfig.Validator) int {
	if n := v.PositiveIntOrZero("MAX_CONCURRENT_JOBS"); n > 0 {
		return n
	}
	return defaultMaxConcurrentJobs
}

// wholeSecondsInRange reads key as a whole number of seconds from lo to hi;
// unset selects fallback. Any other value is a validation failure naming the
// key. The seconds are compared with the range before they become a duration,
// so a value too large for one is refused rather than wrapped into the range.
// It reads JOB_START_TIMEOUT_SECONDS and JOB_TTL_SECONDS.
func wholeSecondsInRange(v *pkgconfig.Validator, key string, fallback, lo, hi time.Duration) time.Duration {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	minSecs, maxSecs := int(lo.Seconds()), int(hi.Seconds())
	n, err := strconv.Atoi(raw)
	if err != nil || n < minSecs || n > maxSecs {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected whole seconds from %d to %d)",
			key, raw, minSecs, maxSecs))
		return fallback
	}
	return time.Duration(n) * time.Second
}

// k8sClientRateLimit reads K8S_CLIENT_QPS and K8S_CLIENT_BURST, whole numbers
// within their ranges; unset selects the default. The burst must be at least
// the QPS. Any other value is a validation failure naming the key.
func k8sClientRateLimit(v *pkgconfig.Validator) (qps, burst int) {
	qps = wholeNumberInRange(v, "K8S_CLIENT_QPS", defaultK8sClientQPS, MinK8sClientQPS, MaxK8sClientQPS)
	burst = wholeNumberInRange(v, "K8S_CLIENT_BURST", defaultK8sClientBurst, MinK8sClientBurst, MaxK8sClientBurst)
	if burst < qps {
		v.Add(fmt.Sprintf("K8S_CLIENT_BURST (%d is below K8S_CLIENT_QPS %d: the burst must be at least the QPS)", burst, qps))
	}
	return qps, burst
}

// wholeNumberInRange reads key as a whole number from lo to hi; unset selects
// fallback. Any other value is a validation failure naming the key.
func wholeNumberInRange(v *pkgconfig.Validator, key string, fallback, lo, hi int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < lo || n > hi {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected a whole number from %d to %d)", key, raw, lo, hi))
		return fallback
	}
	return n
}

func envInt(key string, fallback int) int { return pkgconfig.EnvIntOrDefault(key, fallback) }

// releaseVersion reads CONTINUO_VERSION: empty for a build that is no
// release, otherwise an X.Y.Z release version. Any other value is recorded on
// v, so a version the worker check cannot read stops the component instead of
// turning the check off.
func releaseVersion(v *pkgconfig.Validator) string {
	raw := os.Getenv("CONTINUO_VERSION")
	if raw != "" && !workerconn.IsRelease(raw) {
		v.Add(fmt.Sprintf("CONTINUO_VERSION (invalid value %q: expected an X.Y.Z release version, or empty for a build that is no release)", raw))
	}
	return raw
}
