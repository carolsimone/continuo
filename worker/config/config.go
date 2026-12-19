// Package config loads the worker's configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/domain/imageref"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"golang.org/x/net/http/httpproxy"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Name is the component's name in logs and on every metric series.
const Name = "worker"

// The worker's id and the Job capacity it offers when WORKER_ID and
// WORKER_JOB_CAPACITY are unset, the range of the capacity, how long a
// finished Job is kept, and the request rate limit of its Kubernetes client.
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
	// DefaultKubeClientQPS and DefaultKubeClientBurst are the request rate
	// limit of the worker's Kubernetes client when WORKER_KUBE_CLIENT_QPS and
	// WORKER_KUBE_CLIENT_BURST are unset: at most 100 requests a second, 200
	// at once. min and max bound each, the chart's worker.kubeClientQPS and
	// worker.kubeClientBurst ranges.
	DefaultKubeClientQPS   = 100
	DefaultKubeClientBurst = 200
	minKubeClientQPS       = 1
	maxKubeClientQPS       = 1000
	minKubeClientBurst     = 1
	maxKubeClientBurst     = 2000
	// defaultFileCacheBytes, MinFileCacheBytes and MaxFileCacheBytes are
	// how many bytes the copies of the inputs that never change may take
	// in the worker's file folder (WORKER_FILE_CACHE_BYTES): its default
	// and the range the worker accepts, the chart's
	// worker.files.cacheBytes range.
	defaultFileCacheBytes = 2 << 30
	MinFileCacheBytes     = 64 << 20
	MaxFileCacheBytes     = 1 << 40
	// defaultFileBufferBytes, MinFileBufferBytes and MaxFileBufferBytes are
	// how many bytes the inputs the worker buffers to check their stamps may
	// take on its disk at once (WORKER_FILE_BUFFER_BYTES): its default and the
	// range the worker accepts, the chart's worker.files.bufferBytes range.
	defaultFileBufferBytes = 1 << 30
	MinFileBufferBytes     = 64 << 20
	MaxFileBufferBytes     = 1 << 40
	// defaultFileStreams and MaxFileStreams are how many file transfers to
	// and from execution-controller run at once (WORKER_FILE_STREAMS); the
	// chart's worker.files.streams reaches up to MaxFileStreams.
	defaultFileStreams = 8
	MaxFileStreams     = 256
	// LargestDeadlineCap is the largest WORKER_MAX_DEADLINE_SECONDS, the
	// longest deadline a recipe may be allowed to give its Job, and its
	// default: the longest a container may run (pkgconfig.MaxTaskTimeout, a
	// node's longest timeout too) plus the longest start timeout
	// (pkgconfig.MaxJobStartTimeout), the longest deadline
	// execution-controller writes. smallestDeadlineCap is the smallest the
	// worker accepts.
	LargestDeadlineCap  = uint32((pkgconfig.MaxTaskTimeout + pkgconfig.MaxJobStartTimeout) / time.Second)
	smallestDeadlineCap = 60
	// defaultScratchSizeLimit, MinScratchSizeLimit and MaxScratchSizeLimit
	// are how many bytes each scratch folder of a Job may hold
	// (WORKER_SCRATCH_SIZE_LIMIT): its default and the range the worker
	// accepts, the chart's worker.recipes.scratchSizeLimit range.
	defaultScratchSizeLimit = 10 << 30
	MinScratchSizeLimit     = 64 << 20
	MaxScratchSizeLimit     = 1 << 40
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
	// KubeClientQPS and KubeClientBurst are the request rate limit of the
	// worker's Kubernetes client, which every request of the worker to its
	// cluster's API server waits for: at most KubeClientQPS requests a second
	// and KubeClientBurst at once (WORKER_KUBE_CLIENT_QPS,
	// WORKER_KUBE_CLIENT_BURST).
	KubeClientQPS   int
	KubeClientBurst int
	// Version is the continuo release this build belongs to (CONTINUO_VERSION),
	// empty for a build that is no release.
	Version string
	// HTTPPort serves /health, /ready and /livez (HTTP_PORT).
	HTTPPort string
	// MetricsPort serves /metrics (METRICS_PORT).
	MetricsPort int
	// ShutdownGrace bounds the graceful shutdown (SHUTDOWN_GRACE).
	ShutdownGrace time.Duration
	// Image is the worker's own image (WORKER_IMAGE), which runs the stage-in
	// and stage-out steps of its Jobs.
	Image string
	// FilePort serves the files of the worker's Jobs (WORKER_FILE_PORT), and
	// FileURL is the address the Jobs' pods reach it at (WORKER_FILE_URL,
	// http://host:port).
	FilePort string
	FileURL  string
	// FileDir is the worker's file folder (WORKER_FILE_DIR), which holds the
	// copies of the inputs that never change, the inputs it buffers, the
	// outputs it holds, the failed-log copies and the log backups;
	// FileDirLimitBytes is the size limit of the folder's emptyDir
	// (WORKER_FILE_DIR_SIZE_LIMIT), against which the worker measures how full
	// the folder is; FileCacheBytes is how many bytes the copies may take
	// (WORKER_FILE_CACHE_BYTES), FileBufferBytes how many bytes the inputs it
	// buffers to check their stamps may take at once
	// (WORKER_FILE_BUFFER_BYTES), and
	// FileStreams how many file transfers to and from execution-controller
	// run at once (WORKER_FILE_STREAMS).
	FileDir           string
	FileDirLimitBytes int64
	FileCacheBytes    int64
	FileBufferBytes   int64
	FileStreams       int
	// Rules are the worker's rules about what a recipe may ask for and what a
	// pod's containers may receive and write, with continuo's own images: the
	// continuo-dbt image whose install step is the worker's own copy of the
	// program (CONTINUO_DBT_IMAGE), the images that read a file continuo's
	// side wrote only as data (CONTINUO_IMAGES, a comma-separated list), the
	// repositories a recipe's images may come from (WORKER_ALLOWED_IMAGES, a
	// comma-separated list), the longest deadline a recipe may give its Job
	// (WORKER_MAX_DEADLINE_SECONDS) and each project's secret roles
	// (WORKER_SECRET_ROLES, see secretRoles).
	Rules rules.Rules
	// PolicyConfigMap is the ConfigMap, in Namespace, that holds the
	// customer's policy file (WORKER_POLICY_CONFIGMAP), which the worker
	// watches by name.
	PolicyConfigMap string
	// SettingsConfigMap is the ConfigMap, in Namespace, whose key paused is the
	// customer's pause switch (WORKER_SETTINGS_CONFIGMAP), which the worker
	// watches by name.
	SettingsConfigMap string
	// ScratchSizeLimitBytes is how many bytes each scratch folder of a Job
	// may hold (WORKER_SCRATCH_SIZE_LIMIT, a Kubernetes quantity such as
	// 10Gi): the size limit of its emptyDir.
	ScratchSizeLimitBytes int64
	// MaskPatterns are the extra patterns mask masks in the output of each
	// container with a secret role, beside the values of its Secrets
	// (WORKER_MASK_PATTERNS, a JSON list of Go regular expressions; unset
	// sets none).
	MaskPatterns []string
	// LogStore is how the worker reaches the customer's bucket, which holds
	// the full log of every container its attempts run: the bucket
	// (WORKER_LOG_BUCKET, required), the endpoint of an S3-compatible store
	// (S3_ENDPOINT_URL, empty for AWS S3), the region (AWS_DEFAULT_REGION,
	// us-east-1 when unset) and the keys (AWS_ACCESS_KEY_ID and
	// AWS_SECRET_ACCESS_KEY, each also as a file named by <name>_FILE: both,
	// or neither for the cloud SDK's default credential chain, such as the
	// pod's own cloud identity).
	LogStore objectstore.Config
	// LogPrefix is the folder of the logs in the bucket (WORKER_LOG_PREFIX,
	// continuo-logs when unset), with no slash at either end.
	LogPrefix string
	// ValidationImage is continuo's validation runtime of the install's
	// warehouse engine (VALIDATION_IMAGE), which the images and warehouse
	// checks run.
	ValidationImage string
	// WarehouseEngine is the install's warehouse engine (WAREHOUSE_ENGINE),
	// one of checks.Engines: on an engine with logins the warehouse check
	// also proves that the logins share the candidate schemas.
	WarehouseEngine string
	// JobNetworkPolicy is true while the install puts the Job network policy
	// in the worker's namespace (WORKER_JOB_NETWORK_POLICY on), so the network
	// policy check proves the cluster enforces it; false switches the check
	// off.
	JobNetworkPolicy bool
	// PodIP is the address of the worker's own pod (WORKER_POD_IP, from the
	// downward API's status.podIP), where the network policy check tries the
	// worker's status port; read while JobNetworkPolicy is true.
	PodIP string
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
	cfg := Config{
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
		Image:                         v.Require("WORKER_IMAGE"),
		FilePort:                      filePort(v),
		FileURL:                       fileURL(v),
		FileDir:                       pkgconfig.EnvOrDefault("WORKER_FILE_DIR", "/worker-files"),
		FileDirLimitBytes:             fileDirLimit(v),
		FileCacheBytes:                int64(wholeNumber(v, "WORKER_FILE_CACHE_BYTES", defaultFileCacheBytes, MinFileCacheBytes, MaxFileCacheBytes)),
		FileBufferBytes:               int64(wholeNumber(v, "WORKER_FILE_BUFFER_BYTES", defaultFileBufferBytes, MinFileBufferBytes, MaxFileBufferBytes)),
		FileStreams:                   wholeNumber(v, "WORKER_FILE_STREAMS", defaultFileStreams, 1, MaxFileStreams),
		Rules: rules.Rules{ContinuoDbt: v.Require("CONTINUO_DBT_IMAGE"), ContinuoImages: continuoImages(v),
			AllowedImages: allowedImages(v), MaxDeadlineSeconds: deadlineCap(v), SecretRoles: secretRoles(v)},
		ScratchSizeLimitBytes: scratchSizeLimit(v),
		PolicyConfigMap:       v.Require("WORKER_POLICY_CONFIGMAP"),
		SettingsConfigMap:     v.Require("WORKER_SETTINGS_CONFIGMAP"),
		MaskPatterns:          maskPatterns(v),
		LogStore:              logStore(v),
		LogPrefix:             logPrefix(v),
		ValidationImage:       v.Require("VALIDATION_IMAGE"),
		WarehouseEngine:       warehouseEngine(v),
	}
	cacheFits(v, cfg.FileCacheBytes, cfg.FileDirLimitBytes)
	cfg.JobNetworkPolicy, cfg.PodIP = jobNetworkPolicy(v)
	cfg.KubeClientQPS, cfg.KubeClientBurst = kubeClientRateLimit(v)
	return cfg
}

// CleanupRate is how many finished Jobs a second the worker deletes at most
// once their debugging window passed: a tenth of KubeClientQPS, so a backlog
// of them leaves the rest of the client's rate limit to the requests that
// start and end attempts.
func (c Config) CleanupRate() float64 { return float64(c.KubeClientQPS) / 10 }

// kubeClientRateLimit reads WORKER_KUBE_CLIENT_QPS and
// WORKER_KUBE_CLIENT_BURST, whole numbers within their ranges; unset selects
// the default. A burst below the QPS is recorded on v too, as the chart
// refuses one: the burst is the spike the client sends at once above its
// steady rate.
func kubeClientRateLimit(v *pkgconfig.Validator) (qps, burst int) {
	before := len(v.Missing())
	qps = wholeNumber(v, "WORKER_KUBE_CLIENT_QPS", DefaultKubeClientQPS, minKubeClientQPS, maxKubeClientQPS)
	burst = wholeNumber(v, "WORKER_KUBE_CLIENT_BURST", DefaultKubeClientBurst, minKubeClientBurst, maxKubeClientBurst)
	if len(v.Missing()) == before && burst < qps {
		v.Add(fmt.Sprintf("WORKER_KUBE_CLIENT_BURST (%d is below WORKER_KUBE_CLIENT_QPS %d: the burst must be at least the QPS)", burst, qps))
	}
	return qps, burst
}

// jobNetworkPolicy reads WORKER_JOB_NETWORK_POLICY, required, on or off, and,
// while it is on, WORKER_POD_IP, required, the pod's IP address.
func jobNetworkPolicy(v *pkgconfig.Validator) (bool, string) {
	switch raw := v.Require("WORKER_JOB_NETWORK_POLICY"); raw {
	case "", "off":
		return false, ""
	case "on":
	default:
		v.Add(fmt.Sprintf("WORKER_JOB_NETWORK_POLICY (invalid value %q: expected on or off)", raw))
		return false, ""
	}
	ip := os.Getenv("WORKER_POD_IP")
	switch {
	case ip == "":
		v.Add("WORKER_POD_IP (required while WORKER_JOB_NETWORK_POLICY is on: the pod's address, from the downward API's status.podIP)")
	case net.ParseIP(ip) == nil:
		v.Add(fmt.Sprintf("WORKER_POD_IP (invalid value %q: expected the pod's IP address)", ip))
	}
	return true, ip
}

// warehouseEngine reads WAREHOUSE_ENGINE, required: one of checks.Engines, the
// chart's validation.engine values. The worker stops on any other value,
// rather than check the warehouse as an engine it is not.
func warehouseEngine(v *pkgconfig.Validator) string {
	engine := v.Require("WAREHOUSE_ENGINE")
	if engine != "" && !slices.Contains(checks.Engines(), engine) {
		v.Add(fmt.Sprintf("WAREHOUSE_ENGINE (invalid value %q: expected one of %s)", engine, strings.Join(checks.Engines(), ", ")))
	}
	return engine
}

// logStore reads how the worker reaches the customer's bucket.
func logStore(v *pkgconfig.Validator) objectstore.Config {
	bucket := v.Require("WORKER_LOG_BUCKET")
	if bucket != "" && (strings.Contains(bucket, "/") || strings.TrimSpace(bucket) != bucket) {
		v.Add(fmt.Sprintf("WORKER_LOG_BUCKET (invalid value %q: expected a bucket name, with no s3:// and no folder; the folder goes in WORKER_LOG_PREFIX)", bucket))
	}
	id, secret := v.OptionalSecretValue("AWS_ACCESS_KEY_ID"), v.OptionalSecretValue("AWS_SECRET_ACCESS_KEY")
	switch {
	case id != "" && secret == "":
		v.Add("AWS_ACCESS_KEY_ID (set without AWS_SECRET_ACCESS_KEY: set both, or neither for the default credential chain)")
	case id == "" && secret != "":
		v.Add("AWS_SECRET_ACCESS_KEY (set without AWS_ACCESS_KEY_ID: set both, or neither for the default credential chain)")
	}
	return objectstore.Config{EndpointURL: os.Getenv("S3_ENDPOINT_URL"), Region: pkgconfig.EnvOrDefault("AWS_DEFAULT_REGION", "us-east-1"),
		Bucket: bucket, AccessKeyID: id, SecretAccessKey: secret}
}

// logPrefix reads WORKER_LOG_PREFIX, the folder of the logs in the bucket.
func logPrefix(v *pkgconfig.Validator) string {
	raw := pkgconfig.EnvOrDefault("WORKER_LOG_PREFIX", "continuo-logs")
	prefix := strings.Trim(raw, "/")
	if prefix == "" || path.Clean(prefix) != prefix || slices.Contains(strings.Split(prefix, "/"), "..") {
		v.Add(fmt.Sprintf("WORKER_LOG_PREFIX (invalid value %q: expected a folder such as continuo-logs or teams/data/continuo)", raw))
	}
	return prefix
}

// maskPatterns reads WORKER_MASK_PATTERNS, a JSON list of Go regular
// expressions mask masks every match of; unset or an empty list sets none. A
// value that is no list of texts, or a pattern mask could not honour, is
// invalid (recipe.ParseMaskPatterns, which mask reads its value with too), so the worker never starts a Job
// whose mask would refuse to run.
func maskPatterns(v *pkgconfig.Validator) []string {
	patterns, _, err := recipe.ParseMaskPatterns(os.Getenv("WORKER_MASK_PATTERNS"))
	if err != nil {
		v.Add(fmt.Sprintf("WORKER_MASK_PATTERNS (%v)", err))
		return nil
	}
	return patterns
}

// deadlineCap reads WORKER_MAX_DEADLINE_SECONDS, whole seconds from
// smallestDeadlineCap to LargestDeadlineCap; unset selects LargestDeadlineCap.
func deadlineCap(v *pkgconfig.Validator) uint32 {
	raw := os.Getenv("WORKER_MAX_DEADLINE_SECONDS")
	if raw == "" {
		return LargestDeadlineCap
	}
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || n < smallestDeadlineCap || n > uint64(LargestDeadlineCap) {
		v.Add(fmt.Sprintf("WORKER_MAX_DEADLINE_SECONDS (invalid value %q: expected a whole number from %d to %d)", raw, smallestDeadlineCap, LargestDeadlineCap))
		return LargestDeadlineCap
	}
	return uint32(n)
}

// allowedImages reads WORKER_ALLOWED_IMAGES, required: the repositories a
// recipe's images may come from, separated by commas, each a registry host, a
// host and a path, or a Docker Hub namespace (imageref.ValidRepository).
func allowedImages(v *pkgconfig.Validator) []string {
	entries := commaList("WORKER_ALLOWED_IMAGES")
	for _, entry := range entries {
		if !imageref.ValidRepository(entry) {
			v.Add(fmt.Sprintf("WORKER_ALLOWED_IMAGES (invalid entry %q: expected a registry host, a host and a path, or a Docker Hub namespace, with no scheme, tag or digest)", entry))
			return nil
		}
	}
	if len(entries) == 0 {
		v.Add("WORKER_ALLOWED_IMAGES")
	}
	return entries
}

// commaList returns the entries of the comma-separated variable name, each
// trimmed of spaces, the empty ones left out.
func commaList(name string) []string {
	var entries []string
	for entry := range strings.SplitSeq(os.Getenv(name), ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			entries = append(entries, entry)
		}
	}
	return entries
}

// scratchSizeLimit reads WORKER_SCRATCH_SIZE_LIMIT, a Kubernetes quantity of
// whole bytes from MinScratchSizeLimit to MaxScratchSizeLimit; unset selects
// defaultScratchSizeLimit.
func scratchSizeLimit(v *pkgconfig.Validator) int64 {
	raw := strings.TrimSpace(os.Getenv("WORKER_SCRATCH_SIZE_LIMIT"))
	if raw == "" {
		return defaultScratchSizeLimit
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil || q.Cmp(*resource.NewQuantity(q.Value(), resource.BinarySI)) != 0 ||
		q.Value() < MinScratchSizeLimit || q.Value() > MaxScratchSizeLimit {
		v.Add(fmt.Sprintf("WORKER_SCRATCH_SIZE_LIMIT (invalid value %q: expected a whole number of bytes from 64Mi to 1Ti, such as 10Gi)", raw))
		return defaultScratchSizeLimit
	}
	return q.Value()
}

// fileDirLimit reads WORKER_FILE_DIR_SIZE_LIMIT, required: the size limit of
// the file folder's emptyDir, a Kubernetes quantity of whole bytes above zero
// (the chart passes worker.files.diskSizeLimit, such as 6Gi). The worker stops
// without one, since it could not tell how full its folder is.
func fileDirLimit(v *pkgconfig.Validator) int64 {
	raw := strings.TrimSpace(v.Require("WORKER_FILE_DIR_SIZE_LIMIT"))
	if raw == "" {
		return 0
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil || q.Sign() <= 0 || q.CmpInt64(math.MaxInt64) > 0 || q.Cmp(*resource.NewQuantity(q.Value(), resource.BinarySI)) != 0 {
		v.Add(fmt.Sprintf("WORKER_FILE_DIR_SIZE_LIMIT (invalid value %q: expected a whole number of bytes above zero, such as 6Gi)", raw))
		return 0
	}
	return q.Value()
}

// cacheFits records on v a cache of copies (WORKER_FILE_CACHE_BYTES) of
// filefolder.RoomPercent of the file folder's limit or more: the cache gives
// back room only when it writes a new copy, which a worker that takes no new
// Run never does, so its copies alone could keep the folder too full for the
// worker to take work again. A limit that could not be read is recorded
// already.
func cacheFits(v *pkgconfig.Validator, cacheBytes, limitBytes int64) {
	if limitBytes <= 0 {
		return
	}
	use := filefolder.Use{Bytes: map[string]int64{filefolder.Cache: cacheBytes}, Limit: limitBytes}
	if use.Percent() >= filefolder.RoomPercent {
		v.Add(fmt.Sprintf("WORKER_FILE_CACHE_BYTES (%d is %d%% or more of WORKER_FILE_DIR_SIZE_LIMIT, %d bytes: the copies the worker keeps could hold its file folder at the share at which it takes no new Run; keep it below %d%% of the limit)",
			cacheBytes, filefolder.RoomPercent, limitBytes, filefolder.RoomPercent))
	}
}

// continuoImages reads CONTINUO_IMAGES, required: continuo's own images that
// read a file continuo's side wrote only as data, separated by commas.
func continuoImages(v *pkgconfig.Validator) []string {
	images := commaList("CONTINUO_IMAGES")
	if len(images) == 0 {
		v.Add("CONTINUO_IMAGES")
	}
	return images
}

// filePort reads WORKER_FILE_PORT, 8099 when unset.
func filePort(v *pkgconfig.Validator) string {
	port := pkgconfig.EnvOrDefault("WORKER_FILE_PORT", "8099")
	if !validPort(port) {
		v.Add(fmt.Sprintf("WORKER_FILE_PORT (invalid value %q: expected a whole number from 1 to 65535)", port))
	}
	return port
}

// FileAddress is the host:port of FileURL, at which the pods of the worker's
// Jobs reach its file port.
func (c Config) FileAddress() string {
	return strings.TrimPrefix(c.FileURL, fileScheme)
}

// fileScheme is the scheme of the worker's file URL, which fileURL writes.
const fileScheme = "http://"

// fileURL reads WORKER_FILE_URL, required: the http:// address, with its
// port and no path, at which the pods of the worker's Jobs reach its file
// port.
func fileURL(v *pkgconfig.Validator) string {
	raw := v.Require("WORKER_FILE_URL")
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" || !validPort(u.Port()) ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		v.Add(fmt.Sprintf("WORKER_FILE_URL (invalid value %q: expected http://host:port, with no path)", raw))
		return ""
	}
	return fileScheme + u.Host
}

// wholeNumber reads the environment variable name, a whole number from lo
// to hi; unset selects def.
func wholeNumber(v *pkgconfig.Validator, name string, def, lo, hi int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < lo || n > hi {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected a whole number from %d to %d)", name, raw, lo, hi))
		return def
	}
	return n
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
	n, err := strconv.ParseUint(raw, 10, 32)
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
