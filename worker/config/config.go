// Package config loads the worker's configuration from the environment.
package config

import (
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// Name is the component's name in logs and on every metric series.
const Name = "worker"

// The worker's id and the Job capacity it offers when WORKER_ID and
// WORKER_JOB_CAPACITY are unset, and the range of the capacity.
const (
	defaultWorkerID    = "worker"
	defaultJobCapacity = 50
	// MaxJobCapacity is the largest WORKER_JOB_CAPACITY, the chart's
	// worker.jobCapacity maximum.
	MaxJobCapacity = 10000
)

// WorkerIDPattern is what a worker id must match: 1 to 63 lowercase letters,
// digits or '-', starting and ending with a letter or a digit, as
// execution-controller requires and the chart's worker.id pattern states.
const WorkerIDPattern = `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`

var workerIDPattern = regexp.MustCompile(WorkerIDPattern)

// Config is the worker's runtime configuration, read once at startup.
type Config struct {
	// ExecutionControllerAddr is execution-controller's worker port, host:port
	// (EXECUTION_CONTROLLER_ADDR).
	ExecutionControllerAddr string
	// ExecutionControllerServerName is the name execution-controller's
	// certificate must carry (EXECUTION_CONTROLLER_SERVER_NAME), the host of
	// ExecutionControllerAddr when unset.
	ExecutionControllerServerName string
	// WorkerID is the worker's id (WORKER_ID).
	WorkerID string
	// Namespace is the worker's namespace, where its Secrets are (K8S_NAMESPACE).
	Namespace string
	// IdentitySecret is the Secret the worker keeps its key and certificate in
	// (WORKER_IDENTITY_SECRET), and RegistrationSecret the one it reads its
	// registration token and the worker certificate authority from
	// (WORKER_REGISTRATION_SECRET).
	IdentitySecret     string
	RegistrationSecret string
	// JobCapacity is how many Jobs the worker offers to run at once
	// (WORKER_JOB_CAPACITY).
	JobCapacity uint32
	// Version is the continuo release this build belongs to (CONTINUO_VERSION),
	// empty for a build that is no release.
	Version string
	// HTTPPort serves /health, /ready and /livez (HTTP_PORT).
	HTTPPort string
	// MetricsPort serves /metrics (METRICS_PORT).
	MetricsPort int
	// ShutdownGrace bounds the graceful shutdown (SHUTDOWN_GRACE).
	ShutdownGrace time.Duration
}

// Load reads the configuration, recording missing and invalid values on v.
func Load(v *pkgconfig.Validator) Config {
	addr := v.Require("EXECUTION_CONTROLLER_ADDR")
	serverName := os.Getenv("EXECUTION_CONTROLLER_SERVER_NAME")
	if addr != "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || host == "" {
			v.Add(fmt.Sprintf("EXECUTION_CONTROLLER_ADDR (invalid value %q: expected host:port)", addr))
		} else if serverName == "" {
			serverName = host
		}
	}
	return Config{
		ExecutionControllerAddr:       addr,
		ExecutionControllerServerName: serverName,
		WorkerID:                      workerID(v),
		Namespace:                     v.Require("K8S_NAMESPACE"),
		IdentitySecret:                v.Require("WORKER_IDENTITY_SECRET"),
		RegistrationSecret:            v.Require("WORKER_REGISTRATION_SECRET"),
		JobCapacity:                   jobCapacity(v),
		Version:                       os.Getenv("CONTINUO_VERSION"),
		HTTPPort:                      pkgconfig.EnvOrDefault("HTTP_PORT", "8097"),
		MetricsPort:                   pkgconfig.LoadMetricsPort(v),
		ShutdownGrace:                 pkgconfig.EnvDurationOrDefault("SHUTDOWN_GRACE", 15*time.Second),
	}
}

// workerID reads WORKER_ID, defaultWorkerID when unset. An id
// execution-controller would refuse at registration stops the worker at
// startup instead.
func workerID(v *pkgconfig.Validator) string {
	id := pkgconfig.EnvOrDefault("WORKER_ID", defaultWorkerID)
	if !workerIDPattern.MatchString(id) {
		v.Add(fmt.Sprintf("WORKER_ID (invalid value %q: expected 1 to 63 lowercase letters, digits or '-', starting and ending with a letter or a digit)", id))
	}
	return id
}

// jobCapacity reads WORKER_JOB_CAPACITY, a whole number from 1 to
// MaxJobCapacity; unset selects defaultJobCapacity.
func jobCapacity(v *pkgconfig.Validator) uint32 {
	raw := os.Getenv("WORKER_JOB_CAPACITY")
	if raw == "" {
		return defaultJobCapacity
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > MaxJobCapacity {
		v.Add(fmt.Sprintf("WORKER_JOB_CAPACITY (invalid value %q: expected a whole number from 1 to %d)", raw, MaxJobCapacity))
		return defaultJobCapacity
	}
	return uint32(n)
}
