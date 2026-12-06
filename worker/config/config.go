// Package config loads the worker's configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"golang.org/x/net/http/httpproxy"
)

// Name is the component's name in logs and on every metric series.
const Name = "worker"

// The worker's id and the Job capacity it offers when WORKER_ID and
// WORKER_JOB_CAPACITY are unset, the range of the capacity, and how long a
// finished Job is kept.
const (
	defaultWorkerID    = "worker"
	defaultJobCapacity = 50
	// defaultJobTTL, minJobTTL and maxJobTTL are how long a finished Job is
	// kept once its exit record is stored (JOB_TTL_SECONDS): its default and
	// the range the worker accepts, the chart's execution.jobTTLMinutes.
	defaultJobTTL = 30 * time.Minute
	minJobTTL     = time.Minute
	maxJobTTL     = 7 * 24 * time.Hour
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
	// Proxy is the host:port of the forward proxy the worker tunnels through
	// to ExecutionControllerAddr: the one HTTPS_PROXY (or https_proxy) names,
	// unless NO_PROXY (or no_proxy) excludes the address. Empty: the worker
	// dials directly. gRPC reads the same variables itself; this value names
	// the proxy in logs and errors and never carries the proxy's credentials.
	Proxy string
	// ExecutionControllerServerName is the name execution-controller's
	// certificate must carry (EXECUTION_CONTROLLER_SERVER_NAME), the host of
	// ExecutionControllerAddr when unset.
	ExecutionControllerServerName string
	// WorkerID is the worker's id (WORKER_ID).
	WorkerID string
	// Namespace is the worker's namespace, where its Secrets are and its Jobs
	// run (K8S_NAMESPACE).
	Namespace string
	// JobServiceAccount is the ServiceAccount, with no permissions, every Job
	// pod runs under (JOB_SERVICE_ACCOUNT).
	JobServiceAccount string
	// JobTTL is how long a finished Job is kept once execution-controller
	// stored its exit record, for debugging (JOB_TTL_SECONDS).
	JobTTL time.Duration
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
		Proxy:                         proxyFor(v, addr),
		ExecutionControllerServerName: serverName,
		WorkerID:                      workerID(v),
		Namespace:                     v.Require("K8S_NAMESPACE"),
		JobServiceAccount:             v.Require("JOB_SERVICE_ACCOUNT"),
		JobTTL:                        jobTTL(v),
		IdentitySecret:                v.Require("WORKER_IDENTITY_SECRET"),
		RegistrationSecret:            v.Require("WORKER_REGISTRATION_SECRET"),
		JobCapacity:                   jobCapacity(v),
		Version:                       os.Getenv("CONTINUO_VERSION"),
		HTTPPort:                      pkgconfig.EnvOrDefault("HTTP_PORT", "8097"),
		MetricsPort:                   pkgconfig.LoadMetricsPort(v),
		ShutdownGrace:                 pkgconfig.EnvDurationOrDefault("SHUTDOWN_GRACE", 15*time.Second),
	}
}

// proxyFor returns the host:port of the proxy the worker tunnels through to
// addr, empty when it dials directly. gRPC tunnels with CONNECT over a plain
// TCP connection to the proxy, dials port 443 when the proxy's URL names
// none, and, like Go's own HTTP client, silently dials directly when the
// setting cannot be read. So a set HTTPS_PROXY (or https_proxy) must be
// http://[user:password@]host:port, with an optional trailing '/', or
// host:port; anything else is recorded on v without repeating the value,
// which may carry a password.
func proxyFor(v *pkgconfig.Validator, addr string) string {
	env := httpproxy.FromEnvironment()
	if env.HTTPSProxy == "" {
		return ""
	}
	if err := checkProxy(env.HTTPSProxy); err != nil {
		v.Add("HTTPS_PROXY (" + err.Error() + ")")
		return ""
	}
	if addr == "" {
		return ""
	}
	proxy, err := env.ProxyFunc()(&url.URL{Scheme: "https", Host: addr})
	if err != nil || proxy == nil {
		return ""
	}
	return proxy.Host
}

// checkProxy reports why raw is no proxy the worker can tunnel through. It
// reads raw as Go's proxy setting does: a value with no scheme and host is
// read again with "http://" in front.
func checkProxy(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		u, err = url.Parse("http://" + raw)
	}
	switch {
	case err != nil:
		return errors.New("not a URL: expected http://host:port")
	case u.Scheme != "http":
		return fmt.Errorf("scheme %q: the worker tunnels through an http:// proxy only, expected http://host:port", u.Scheme)
	case u.Hostname() == "" || u.Port() == "":
		return errors.New("expected http://host:port, with the port")
	case !validPort(u.Port()):
		return errors.New("the port is not a whole number from 1 to 65535 without leading zeros")
	case (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "":
		return errors.New("expected http://host:port, with no path")
	}
	return nil
}

// validPort reports whether port is a whole number from 1 to 65535, written
// without leading zeros.
func validPort(port string) bool {
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535 && strconv.Itoa(n) == port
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

// jobTTL reads JOB_TTL_SECONDS, whole seconds from minJobTTL to maxJobTTL;
// unset selects defaultJobTTL.
func jobTTL(v *pkgconfig.Validator) time.Duration {
	raw := os.Getenv("JOB_TTL_SECONDS")
	if raw == "" {
		return defaultJobTTL
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < int(minJobTTL.Seconds()) || n > int(maxJobTTL.Seconds()) {
		v.Add(fmt.Sprintf("JOB_TTL_SECONDS (invalid value %q: expected whole seconds from %d to %d)",
			raw, int(minJobTTL.Seconds()), int(maxJobTTL.Seconds())))
		return defaultJobTTL
	}
	return time.Duration(n) * time.Second
}
