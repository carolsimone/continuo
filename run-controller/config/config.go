package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

// ComponentName names this component as the producer of the dead letters its
// stream consumers write.
const ComponentName = "run-controller"

// The retry budget's default and the range run-controller accepts: the chart's
// runs.taskMaxRetries, 0 to 10.
const (
	DefaultTaskMaxRetries = 2
	MinTaskMaxRetries     = 0
	MaxTaskMaxRetries     = 10
)

// taskMaxRetriesKey names the retry budget stamped on each task run-controller plans.
const taskMaxRetriesKey = "TASK_MAX_RETRIES"

// How many days run-controller keeps an attempt's query list, and the range it
// accepts: the chart's nodeTelemetry.queryListDays, 1 to 36500.
const (
	DefaultQueryListDays = 90
	MinQueryListDays     = 1
	MaxQueryListDays     = 36500
)

// queryListDaysKey names the days run-controller keeps an attempt's query list.
const queryListDaysKey = "NODE_TELEMETRY_QUERY_LIST_DAYS"

// defaultShutdownGrace bounds the graceful-shutdown sequence: the in-flight
// drain plus the infra-close handlers. It is a safe default so no required env
// var is introduced; override with SHUTDOWN_GRACE (e.g. "30s").
const defaultShutdownGrace = 15 * time.Second

// Config holds all configuration for the run-controller component.
type Config struct {
	Redis    pkgconfig.RedisConfig
	Postgres pkgconfig.PostgresConfig

	// S3 locates the object storage holding release topology artifacts.
	// Endpoint, bucket and region are required; empty access keys select the
	// SDK's default credential chain.
	S3 pkgconfig.S3Config

	// gRPC
	GRPCPort int

	// HTTP health
	HealthPort string

	// Retention sweeper — purges processed outbox rows older than
	// RetentionDays, message_processing dedup rows, in any state, older than
	// the longer of RetentionDays and the 30-day replay horizon, and promoted
	// topology releases loaded more than RetentionDays ago that are neither the
	// live release nor named by any run. Both knobs have safe defaults so no
	// configuration is required.
	RetentionDays             int
	RetentionSweepIntervalMin int

	// ShutdownGrace bounds the graceful-shutdown drain + infra teardown.
	ShutdownGrace time.Duration

	// IgnoredPoolKeys names DB_POOL_SIZE and DB_MAX_OVERFLOW when they are set.
	// run-controller does not read them: its pool limits come from DB_MAX_OPEN_CONNS
	// and DB_MAX_IDLE_CONNS.
	IgnoredPoolKeys []string

	// Maintenance is MAINTENANCE_ENABLED: while true, run-controller skips cron fires and
	// refuses the RPCs that start runs.
	Maintenance bool

	// MetricsPort is the port the Prometheus /metrics listener binds (METRICS_PORT).
	MetricsPort int

	// TaskMaxRetries is TASK_MAX_RETRIES: how many retries each task run-controller
	// plans gets after its first attempt, stamped on the task when its run is
	// created.
	TaskMaxRetries int32

	// TaskTimeout is TASK_TIMEOUT_SECONDS: how long the container of a task
	// whose node declares no timeout may run, sent on each such dispatch.
	TaskTimeout time.Duration

	// QueryListRetention is NODE_TELEMETRY_QUERY_LIST_DAYS: how long after an
	// attempt's end run-controller keeps its query list. The retention sweeper
	// deletes older ones; the attempt keeps the totals of its queries.
	QueryListRetention time.Duration

	// WarehouseEngine is WAREHOUSE_ENGINE, the install's warehouse engine
	// (postgres when unset), named in the reasons of seed loads.
	WarehouseEngine string

	// WarehouseFamily is the family of WarehouseEngine: what a seed's load
	// drops, and so which views a run rebuilds after it, depends on it. An
	// engine without a family is recorded on the validator, so run-controller
	// refuses to start.
	WarehouseFamily warehouse.Family
}

// Load reads configuration from environment variables.
// v accumulates missing required vars; check v.Missing() after calling.
func Load(v *pkgconfig.Validator) Config {
	engine, family := pkgconfig.LoadWarehouse(v)
	return Config{
		Redis:    pkgconfig.LoadRedisFromAddr(v),
		Postgres: pkgconfig.LoadPostgres(v),
		S3:       pkgconfig.LoadS3(v),

		GRPCPort:   envInt("GRPC_PORT", 50051),
		HealthPort: env("HEALTH_PORT", "8082"),

		RetentionDays:             envInt("RETENTION_DAYS", 7),
		RetentionSweepIntervalMin: envInt("RETENTION_SWEEP_INTERVAL_MINUTES", 60),

		ShutdownGrace: pkgconfig.EnvDurationOrDefault("SHUTDOWN_GRACE", defaultShutdownGrace),

		IgnoredPoolKeys: setKeys("DB_POOL_SIZE", "DB_MAX_OVERFLOW"),

		Maintenance: pkgconfig.LoadMaintenance(v),

		MetricsPort: pkgconfig.LoadMetricsPort(v),

		TaskMaxRetries: taskMaxRetries(v),
		TaskTimeout:    pkgconfig.LoadTaskTimeout(v),

		QueryListRetention: queryListRetention(v),

		WarehouseEngine: engine,
		WarehouseFamily: family,
	}
}

// taskMaxRetries reads TASK_MAX_RETRIES, a whole number from MinTaskMaxRetries
// to MaxTaskMaxRetries; unset selects DefaultTaskMaxRetries.
func taskMaxRetries(v *pkgconfig.Validator) int32 {
	return wholeNumber(v, taskMaxRetriesKey, DefaultTaskMaxRetries, MinTaskMaxRetries, MaxTaskMaxRetries)
}

// queryListRetention reads NODE_TELEMETRY_QUERY_LIST_DAYS, a whole number of
// days from MinQueryListDays to MaxQueryListDays; unset selects
// DefaultQueryListDays.
func queryListRetention(v *pkgconfig.Validator) time.Duration {
	days := wholeNumber(v, queryListDaysKey, DefaultQueryListDays, MinQueryListDays, MaxQueryListDays)
	return time.Duration(days) * 24 * time.Hour
}

// wholeNumber reads key, a whole number from lowest to highest; unset selects
// byDefault. Any other value is recorded on v, so run-controller refuses to
// start.
func wholeNumber(v *pkgconfig.Validator, key string, byDefault, lowest, highest int32) int32 {
	raw := os.Getenv(key)
	if raw == "" {
		return byDefault
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < int64(lowest) || n > int64(highest) {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected a whole number from %d to %d)", key, raw, lowest, highest))
		return byDefault
	}
	return int32(n)
}

// setKeys returns the keys among keys that are set to a non-empty value.
func setKeys(keys ...string) []string {
	var set []string
	for _, key := range keys {
		if os.Getenv(key) != "" {
			set = append(set, key)
		}
	}
	return set
}

func env(key, fallback string) string     { return pkgconfig.EnvOrDefault(key, fallback) }
func envInt(key string, fallback int) int { return pkgconfig.EnvIntOrDefault(key, fallback) }
