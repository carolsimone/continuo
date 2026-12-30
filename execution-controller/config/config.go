package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// ComponentName names this component as the producer of the dead letters its
// stream consumers write.
const ComponentName = "execution-controller"

// defaultShutdownGrace bounds the graceful-shutdown sequence: the in-flight
// drain plus the infra-close handlers. Override with SHUTDOWN_GRACE (e.g. "30s").
const defaultShutdownGrace = 15 * time.Second

// defaultMaxConcurrentJobs is the admission cap when MAX_CONCURRENT_JOBS is unset.
const defaultMaxConcurrentJobs = 50

// minTenantJobShare is the smallest Job share TENANT_JOB_SHARES may give a
// tenant, the chart's execution.tenantJobShares minimum.
const minTenantJobShare = 1

// Each tenant's quota on the worker port when TENANT_FILE_STREAMS,
// TENANT_FILE_BYTES_PER_SECOND and TENANT_OUTPUT_BYTES_PER_SECOND are unset,
// the chart's execution.tenantQuotas defaults: room for a worker's own file
// streams (worker.files.streams, 8) and its reads of logs (4), and rates no
// single tenant reaches today.
const (
	defaultTenantFileStreams          = 16
	defaultTenantFileBytesPerSecond   = 1 << 30
	defaultTenantOutputBytesPerSecond = 64 << 20
)

// The smallest quota a tenant may have, the chart's execution.tenantQuotas
// minimums: one file stream, and rates of at least one chunk of a file
// (workerprotocol.FileChunkBytes) and of output (OutputChunkBytes) a second,
// so a chunk never waits longer than a second for the rate.
const (
	minTenantFileStreams          = 1
	minTenantFileBytesPerSecond   = workerprotocol.FileChunkBytes
	minTenantOutputBytesPerSecond = workerprotocol.OutputChunkBytes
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
	// ObjectEncryptionKey is the install key every tenant's files in S3 are
	// sealed with keys derived from (OBJECT_ENCRYPTION_KEY): the failed-log
	// copies, run results and every file the worker stages. The component
	// refuses to start without it.
	ObjectEncryptionKey []byte

	// Retention sweeper: processed execution_outbox rows are deleted after
	// RetentionDays, message_processing dedup rows after the longer of
	// RetentionDays and the 30-day replay horizon. Both have safe defaults.
	RetentionDays             int
	RetentionSweepIntervalMin int

	HTTPPort int

	// MaxConcurrentJobs is the Job capacity: it caps the deployments holding it
	// (reserved, starting, running or terminating) across every replica.
	MaxConcurrentJobs int
	// TenantJobShares is each tenant's Job share (TENANT_JOB_SHARES): how many
	// Jobs the tenant may run at once by its own setting. A tenant it does not
	// name gets MaxConcurrentJobs.
	TenantJobShares map[string]int
	// TenantQuotas is each tenant's quota on the worker port: its own
	// (TENANT_QUOTAS), each field it leaves out, and every other tenant's
	// whole quota, taken from TENANT_FILE_STREAMS, TENANT_FILE_BYTES_PER_SECOND
	// and TENANT_OUTPUT_BYTES_PER_SECOND.
	TenantQuotas model.TenantQuotas
	// JobMachineTimeout is how long an attempt's Job may wait, from its
	// creation, until its pod has a machine (JOB_MACHINE_TIMEOUT_SECONDS); the
	// recipe carries it as the Job's machine timeout.
	JobMachineTimeout time.Duration
	// JobStartTimeout is how long the worker has, from a launch, to create
	// the attempt's Job, and how long its pod may take, once it has a machine,
	// to start any container (JOB_START_TIMEOUT_SECONDS); the recipe carries
	// it as the Job's start timeout.
	JobStartTimeout time.Duration
	// ErrorMessageMaxLength truncates the error message recorded for a failed Job.
	ErrorMessageMaxLength int

	// ShutdownGrace bounds the graceful-shutdown drain + infra teardown.
	ShutdownGrace time.Duration

	// TaskTimeout is TASK_TIMEOUT_SECONDS: how long the container of every
	// validation, seed-build, compile and table check Job may run. A task's own timeout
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
	// the seed load macro, continuo's seed materialization for Trino, which
	// loads the seed without dropping its table. pkg/warehouse states it for
	// WAREHOUSE_ENGINE, the install's warehouse engine (postgres when unset):
	// true on Trino, whose dbt-trino load drops the table and creates it again
	// on every load, and false on Postgres and DuckDB, where dbt's own load
	// keeps the table. An engine continuo does not support is recorded on the
	// validator, so execution-controller refuses to start.
	SeedLoadMacro bool

	// WarehouseEngine is the install's warehouse engine (WAREHOUSE_ENGINE,
	// postgres when unset), whose empty seed load a release check's seed build
	// runs through continuo-dbt (--empty-seed): every supported engine has one.
	WarehouseEngine string
}

// Load reads configuration from environment variables. v accumulates missing
// required vars; check v.Missing() after calling.
func Load(v *pkgconfig.Validator) Config {
	// The setup step of every dbt Job whose team container runs continuo-dbt
	// copies the program from the image CONTINUO_DBT_IMAGE names (the chart
	// sets it on the shared ConfigMap). The recipe builder reads it through
	// os.Getenv; no default image can be assumed, so a missing one fails at
	// boot rather than writing recipes whose pods cannot start.
	_ = v.Require("CONTINUO_DBT_IMAGE")

	engine, _ := pkgconfig.LoadWarehouse(v)
	// LoadWarehouse has recorded an unsupported engine on v; it then has no
	// seed load macro.
	seedLoadMacro, _ := warehouse.SeedLoadMacro(engine)

	return Config{
		Redis:    pkgconfig.LoadRedis(v),
		Postgres: pkgconfig.LoadPostgres(v),
		S3:       pkgconfig.LoadS3(v),

		ObjectEncryptionKey: pkgconfig.LoadObjectEncryptionKey(v),

		RetentionDays:             envInt("RETENTION_DAYS", 7),
		RetentionSweepIntervalMin: envInt("RETENTION_SWEEP_INTERVAL_MINUTES", 60),

		HTTPPort:              envInt("HTTP_PORT", 8084),
		MaxConcurrentJobs:     maxConcurrentJobs(v),
		TenantJobShares:       tenantJobShares(v),
		TenantQuotas:          tenantQuotas(v),
		JobMachineTimeout:     wholeSecondsInRange(v, "JOB_MACHINE_TIMEOUT_SECONDS", pkgconfig.DefaultJobMachineTimeout, pkgconfig.MinJobMachineTimeout, pkgconfig.MaxJobMachineTimeout),
		JobStartTimeout:       wholeSecondsInRange(v, "JOB_START_TIMEOUT_SECONDS", pkgconfig.DefaultJobStartTimeout, pkgconfig.MinJobStartTimeout, pkgconfig.MaxJobStartTimeout),
		ErrorMessageMaxLength: envInt("ERROR_MESSAGE_MAX_LENGTH", 4096),

		ShutdownGrace: pkgconfig.EnvDurationOrDefault("SHUTDOWN_GRACE", defaultShutdownGrace),

		TaskTimeout: pkgconfig.LoadTaskTimeout(v),

		MetricsPort: pkgconfig.LoadMetricsPort(v),

		WorkerGRPCPort:   wholeNumberInRange(v, "WORKER_GRPC_PORT", defaultWorkerGRPCPort, 1, 65535),
		InternalGRPCPort: wholeNumberInRange(v, "INTERNAL_GRPC_PORT", defaultInternalGRPCPort, 1, 65535),
		WorkerPKIDir:     pkgconfig.EnvOrDefault("WORKER_PKI_DIR", defaultWorkerPKIDir),
		Version:          releaseVersion(v),

		SeedLoadMacro:   seedLoadMacro,
		WarehouseEngine: engine,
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
// It reads JOB_MACHINE_TIMEOUT_SECONDS and JOB_START_TIMEOUT_SECONDS.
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

// tenantJobShares reads TENANT_JOB_SHARES, one JSON object, with nothing after
// it, of tenant to Job share, each share a whole number of at least
// minTenantJobShare; unset names no share. Any other value is a validation
// failure naming the key, and the shares read are none.
func tenantJobShares(v *pkgconfig.Validator) map[string]int {
	raw := strings.TrimSpace(os.Getenv("TENANT_JOB_SHARES"))
	shares := map[string]int{}
	if raw == "" {
		return shares
	}
	var read map[string]any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&read); err != nil || read == nil || !nothingFollows(dec) {
		v.Add(fmt.Sprintf("TENANT_JOB_SHARES (invalid value %q: expected a JSON object of tenant to a whole number of at least %d)", raw, minTenantJobShare))
		return map[string]int{}
	}
	for tenant, value := range read {
		n, isNumber := value.(json.Number)
		share, err := strconv.Atoi(n.String())
		if tenant == "" || !isNumber || err != nil || share < minTenantJobShare {
			v.Add(fmt.Sprintf("TENANT_JOB_SHARES (invalid share %v of tenant %q: expected a whole number of at least %d for a named tenant)", value, tenant, minTenantJobShare))
			return map[string]int{}
		}
		shares[tenant] = share
	}
	return shares
}

// tenantQuotas reads every tenant's quota from TENANT_FILE_STREAMS,
// TENANT_FILE_BYTES_PER_SECOND and TENANT_OUTPUT_BYTES_PER_SECOND, and each
// tenant's own from TENANT_QUOTAS: one JSON object, with nothing after it, of
// tenant to an object of fileStreams, fileBytesPerSecond and
// outputBytesPerSecond, each whole number at least its minimum, each one it
// leaves out taken from the first three. Any other value is a validation
// failure naming the key.
func tenantQuotas(v *pkgconfig.Validator) model.TenantQuotas {
	def := model.TenantQuota{
		FileStreams:          quotaSetting(v, "TENANT_FILE_STREAMS", defaultTenantFileStreams, minTenantFileStreams),
		FileBytesPerSecond:   quotaSetting(v, "TENANT_FILE_BYTES_PER_SECOND", defaultTenantFileBytesPerSecond, minTenantFileBytesPerSecond),
		OutputBytesPerSecond: quotaSetting(v, "TENANT_OUTPUT_BYTES_PER_SECOND", defaultTenantOutputBytesPerSecond, minTenantOutputBytesPerSecond),
	}
	raw := strings.TrimSpace(os.Getenv("TENANT_QUOTAS"))
	if raw == "" {
		return model.NewTenantQuotas(def, nil)
	}
	invalid := func(why string) model.TenantQuotas {
		v.Add(fmt.Sprintf("TENANT_QUOTAS (invalid value %q: %s)", raw, why))
		return model.NewTenantQuotas(def, nil)
	}
	var read map[string]map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &read); err != nil || read == nil {
		return invalid("expected a JSON object of tenant to an object of fileStreams, fileBytesPerSecond and outputBytesPerSecond")
	}
	// quotaField is one field of a tenant's own quota: its JSON name, its
	// minimum and where its value goes.
	type quotaField struct {
		name string
		min  int
		into func(*model.TenantQuota) *int
	}
	fields := []quotaField{
		{"fileStreams", minTenantFileStreams, func(q *model.TenantQuota) *int { return &q.FileStreams }},
		{"fileBytesPerSecond", minTenantFileBytesPerSecond, func(q *model.TenantQuota) *int { return &q.FileBytesPerSecond }},
		{"outputBytesPerSecond", minTenantOutputBytesPerSecond, func(q *model.TenantQuota) *int { return &q.OutputBytesPerSecond }},
	}
	own := make(map[string]model.TenantQuota, len(read))
	// Tenants and fields are read in name order, so the failure a value
	// gives is the same on every start.
	for _, tenant := range slices.Sorted(maps.Keys(read)) {
		got := read[tenant]
		switch {
		case tenant == "":
			return invalid("a quota names no tenant")
		case got == nil:
			return invalid(fmt.Sprintf("the quota of tenant %q is no object", tenant))
		}
		for _, name := range slices.Sorted(maps.Keys(got)) {
			if !slices.ContainsFunc(fields, func(f quotaField) bool { return f.name == name }) {
				return invalid(fmt.Sprintf("tenant %q has %q, which is no quota", tenant, name))
			}
		}
		quota := def
		for _, f := range fields {
			value, ok := got[f.name]
			if !ok {
				continue
			}
			var n int
			// A null is refused rather than read as a field left out.
			if string(value) == "null" || json.Unmarshal(value, &n) != nil || n < f.min || n > maxQuota {
				return invalid(fmt.Sprintf("%s of tenant %q must be a whole number from %d to %d", f.name, tenant, f.min, maxQuota))
			}
			*f.into(&quota) = n
		}
		own[tenant] = quota
	}
	return model.NewTenantQuotas(def, own)
}

// maxQuota is the largest quota value execution-controller takes, the
// chart's execution.tenantQuotas maximum: a token bucket holds a second's
// worth of a rate, and every value fits an int on every platform.
const maxQuota = 1<<31 - 1

// quotaSetting reads key as a whole number from min to maxQuota, def when it
// is unset; any other value is a validation failure naming key.
func quotaSetting(v *pkgconfig.Validator, key string, def, min int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < min || n > maxQuota {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected a whole number from %d to %d)", key, raw, min, maxQuota))
		return def
	}
	return n
}

// nothingFollows reports whether dec has read the whole input: no value, and
// no stray delimiter, follows what it decoded.
func nothingFollows(dec *json.Decoder) bool {
	return errors.Is(dec.Decode(&struct{}{}), io.EOF)
}
