// worker is the component that runs continuo's Jobs where the data lives. It
// opens one connection to execution-controller, with mutual TLS: it registers
// with its registration token when it has no usable certificate, keeps its
// key and certificate in its identity Secret, says Hello, exchanges
// heartbeats, reports its clock offset, and connects again with a growing
// wait when the connection ends. It tunnels through the proxy HTTPS_PROXY
// names, and when a proxy opens the traffic it says so in its log and on
// /status. Its own metrics are served on METRICS_PORT, and the files its Jobs
// read and write on WORKER_FILE_PORT. On WORKER_TELEMETRY_PORT it takes the
// node telemetry of its Jobs' pods, which it tells execution-controller while an
// attempt runs and in its exit record. Once the record is stored it sends
// the attempt's spans to the tenant's own OpenTelemetry receiver, when the tenant
// set one (WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT). It writes the full log of every
// container its Jobs run into the customer's bucket (WORKER_LOG_BUCKET) as
// the container prints it, and reads it from there when execution-controller
// asks (ReadLog).
//
// Run as "worker stage-in" or "worker stage-out", the same binary is the
// stage step of a Job's pod (adapters/stage): it moves the files its
// environment lists through the worker's file port, and exits. Run as "worker
// check-sql <folder> <schema>", it writes the SQL the warehouse check's Jobs
// build from, and exits. Run as "worker check-network <file address>
// <telemetry address> <status address>", it is the network policy check's step
// (adapters/netcheck): it tries what a Job pod may and may not reach, prints its
// verdict, and exits.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	nethttp "net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/worker/adapters/clusterkeys"
	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/adapters/diskspool"
	"github.com/carolsimone/continuo/worker/adapters/fileserver"
	"github.com/carolsimone/continuo/worker/adapters/foldersize"
	"github.com/carolsimone/continuo/worker/adapters/grpccarrier"
	"github.com/carolsimone/continuo/worker/adapters/http"
	"github.com/carolsimone/continuo/worker/adapters/k8saccess"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/adapters/k8spolicy"
	"github.com/carolsimone/continuo/worker/adapters/k8ssecrets"
	"github.com/carolsimone/continuo/worker/adapters/k8ssettings"
	"github.com/carolsimone/continuo/worker/adapters/logbucket"
	"github.com/carolsimone/continuo/worker/adapters/memlimit"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/adapters/netcheck"
	"github.com/carolsimone/continuo/worker/adapters/otlpexport"
	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/files"
	"github.com/carolsimone/continuo/worker/service/foldercheck"
	"github.com/carolsimone/continuo/worker/service/livenumbers"
	"github.com/carolsimone/continuo/worker/service/liveoutput"
	"github.com/carolsimone/continuo/worker/service/logreads"
	"github.com/carolsimone/continuo/worker/service/spanexport"
	"github.com/carolsimone/continuo/worker/service/startupchecks"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	if len(os.Args) > 1 {
		os.Exit(runStep(os.Args[1]))
	}
	// The logger writes at the level LOG_LEVEL names. An unknown level is
	// recorded on v, and the missing-configuration check below stops the
	// component once this logger can report it.
	v := &pkgconfig.Validator{}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}))

	cfg := config.Load(v)
	if missing := v.Missing(); len(missing) > 0 {
		logger.Error("missing or invalid env vars", "vars", strings.Join(missing, ", "))
		os.Exit(1)
	}
	logger.Info("Starting worker component", "worker", cfg.WorkerID, "execution_controller", cfg.ExecutionControllerAddr, "proxy", cfg.Proxy)
	// Go's soft memory limit: 90% of the container's memory limit, so Go
	// frees memory before Kubernetes kills the worker for it. A GOMEMLIMIT
	// the operator sets wins.
	limit, err := memlimit.Decide(os.DirFS(memlimit.Root), os.Getenv("GOMEMLIMIT"))
	if err != nil {
		logger.Error("Failed to read the container's memory limit", "error", err)
		os.Exit(1)
	}
	memlimit.Apply(limit, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lifecycleManager := lifecycle.NewApplicationLifecycle(logger)
	lifecycleManager.SetupSignalHandlers(cancel, cfg.ShutdownGrace)

	liveReg := liveness.NewRegistry()
	metricsReg := pkgmetrics.New(config.Name)
	startup := liveReg.AddStartupGate()

	status := http.NewStatus(cfg.Proxy)
	healthServer := http.NewServer(cfg.HTTPPort, liveReg, status, logger)
	if err := healthServer.Listen(); err != nil {
		logger.Error("Failed to bind the health port", "port", cfg.HTTPPort, "error", err)
		os.Exit(1)
	}
	go func() {
		if err := healthServer.Start(); err != nil {
			logger.Error("Health server error", "error", err)
		}
	}()
	metricsServer, err := pkgmetrics.Listen(cfg.MetricsPort, metricsReg, logger)
	if err != nil {
		logger.Error("Failed to bind the metrics port", "port", cfg.MetricsPort, "error", err)
		os.Exit(1)
	}
	go func() {
		if err := metricsServer.Serve(); err != nil {
			logger.Error("Metrics server error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(healthServer.Shutdown)
	lifecycleManager.RegisterShutdownHandler(metricsServer.Shutdown)

	// The file port and the telemetry port are bound now, before the first
	// outgoing connection, so none of the worker's own connections can hold
	// them; each serves once its service below exists.
	fileServer := fileserver.NewServer(cfg.FilePort, logger)
	if err := fileServer.Listen(); err != nil {
		logger.Error("Failed to bind the file port", "port", cfg.FilePort, "error", err)
		os.Exit(1)
	}
	telemetryServer := telemetryport.NewServer(cfg.TelemetryPort, logger)
	if err := telemetryServer.Listen(); err != nil {
		logger.Error("Failed to bind the telemetry port", "port", cfg.TelemetryPort, "error", err)
		os.Exit(1)
	}

	// The worker's own metrics count each refusal by its rule, the owner's
	// refused Runs and the files service's refused inputs alike, and record
	// how long each request of its Kubernetes client waited at the client's
	// rate limit, from its first request on.
	observed := workermetrics.New(metricsReg)
	observed.RecordKubernetesClientWaits()

	// The worker reads and writes only its own two Secrets, by name, in its
	// own namespace: KUBECONFIG when set (local development), otherwise the
	// pod's ServiceAccount, reaching its own cluster's API server directly
	// whatever HTTPS_PROXY says. Every request it sends its cluster waits
	// for one rate limit, WORKER_KUBE_CLIENT_QPS a second and
	// WORKER_KUBE_CLIENT_BURST at once.
	clientset, err := kubernetesClient(cfg.KubeClientQPS, cfg.KubeClientBurst)
	if err != nil {
		logger.Error("Failed to build the Kubernetes client", "error", err)
		os.Exit(1)
	}
	secrets := k8ssecrets.New(clientset, cfg.Namespace, cfg.IdentitySecret, cfg.RegistrationSecret)

	// The worker signs its Jobs' file links with a key it keeps in its
	// identity Secret, so a restart breaks no link of a Job already running.
	linkKey, err := secrets.FileLinkKey(ctx, filelink.NewKey)
	if err != nil {
		logger.Error("Failed to read the file link key", "error", err)
		os.Exit(1)
	}
	links, err := filelink.NewSigner(linkKey)
	if err != nil {
		logger.Error("The file link key in the identity Secret is unusable; delete its key "+k8ssecrets.FileLinkKey+" to make a new one", "error", err)
		os.Exit(1)
	}
	// The worker's Jobs: it watches them and their pods, finds the ones it
	// created before a restart by their labels and notes, and follows each
	// attempt to its sealed exit record.
	jobs := k8sjobs.New(clientset, k8sjobs.Settings{Namespace: cfg.Namespace, WorkerID: cfg.WorkerID,
		JobServiceAccount: cfg.JobServiceAccount, JobTTL: cfg.JobTTL,
		Steps: k8sjobs.Steps{Image: cfg.Image, URL: cfg.FileURL, Links: links}, TelemetryURL: cfg.TelemetryURL, Rules: cfg.Rules,
		ScratchSizeLimitBytes: cfg.ScratchSizeLimitBytes, Sizes: cfg.JobSizes, MaskPatterns: cfg.MaskPatterns})
	if err := jobs.Watch(ctx); err != nil {
		logger.Error("Failed to watch the worker's Jobs", "error", err)
		os.Exit(1)
	}
	// The customer's policy file: the worker watches its ConfigMap by name, so a
	// change applies within seconds, with no restart. While it is missing, or
	// holds a file that cannot be read, the owner refuses every Run not_ready,
	// the connector reports the worker not ready, and /ready lists the check.
	policies := k8spolicy.New(clientset, cfg.Namespace, cfg.PolicyConfigMap, logger)
	if err := policies.Watch(ctx); err != nil {
		logger.Error("Failed to watch the policy ConfigMap", "config_map", cfg.PolicyConfigMap, "error", err)
		os.Exit(1)
	}
	liveReg.AddDependencyProbe(string(pkgmodel.WorkerCheckPolicyFile), time.Second, func(context.Context) error {
		_, err := policies.Current()
		return err
	})
	// The customer's pause switch, the key paused of the worker's settings
	// ConfigMap, which the worker watches by name, so a change applies within
	// seconds, with no restart. While it is on, or the worker cannot read it,
	// the owner refuses every new Run not_ready and the connector reports the
	// worker not ready, naming the check pause, while the Jobs already running
	// finish. /ready leaves the pause out: a paused worker is a healthy pod,
	// so a `helm upgrade --wait` or `kubectl rollout status` that pauses it
	// ends.
	settings := k8ssettings.New(clientset, cfg.Namespace, cfg.SettingsConfigMap, logger)
	if err := settings.Watch(ctx); err != nil {
		logger.Error("Failed to watch the settings ConfigMap", "config_map", cfg.SettingsConfigMap, "error", err)
		os.Exit(1)
	}
	// The maximum Job size, the key maxJobSize of the same ConfigMap: the owner
	// refuses a Run whose node asks for more, the connector tells the maximum to
	// execution-controller, and while it cannot be read the worker takes no new
	// Run, naming the check max_job_size, which /ready lists.
	maxJobSize := settings.MaxJobSize()
	liveReg.AddDependencyProbe(string(pkgmodel.WorkerCheckMaxJobSize), time.Second, func(context.Context) error {
		_, err := maxJobSize.Current()
		return err
	})
	// The customer's bucket: every container's full log goes there as the
	// container prints it, with a log backup in the worker's file folder until
	// the bucket holds it; while the bucket cannot be written the log backups
	// wait for it, the worker is not ready (start-up check 6, which runs again
	// every minute), and /ready lists the check.
	store, err := objectstore.New(ctx, cfg.LogStore)
	if err != nil {
		logger.Error("Failed to build the client of the customer's bucket", "bucket", cfg.LogStore.Bucket, "error", err)
		os.Exit(1)
	}
	bucket := logbucket.New(store, cfg.LogStore.Bucket, cfg.LogPrefix)
	logSpool, err := diskspool.New(filepath.Join(cfg.FileDir, filefolder.Logs))
	if err != nil {
		logger.Error("Failed to prepare the log spool", "error", err)
		os.Exit(1)
	}
	// The failed-log copy of each log the worker follows waits on its disk
	// until its attempt's exit record is sealed, so a failed attempt's copy
	// goes to execution-controller from the disk, never whole from memory.
	failedLogs, err := diskspool.New(filepath.Join(cfg.FileDir, filefolder.FailedLogs))
	if err != nil {
		logger.Error("Failed to prepare the folder of the failed-log copies", "error", err)
		os.Exit(1)
	}
	copies := bucketlogs.New(bucketlogs.Config{}, jobs, bucket, logSpool, failedLogs, logger)
	lifecycleManager.Go(func() { copies.Run(ctx) })
	liveReg.AddDependencyProbe(string(pkgmodel.WorkerCheckLogBucket), time.Second, func(context.Context) error { return copies.Problem() })
	// The copies of the inputs that never change, kept in the file folder
	// within WORKER_FILE_CACHE_BYTES, so the pods of one release cause one
	// download.
	cache, err := diskfiles.NewCache(filepath.Join(cfg.FileDir, filefolder.Cache), cfg.FileCacheBytes)
	if err != nil {
		logger.Error("Failed to prepare the file cache", "error", err)
		os.Exit(1)
	}
	// The file folder check measures the folder every 15 seconds against its
	// limit: from 90% of the limit the worker is not ready and takes no new
	// Run, until the folder holds less than 75%, so it stops filling the folder
	// before Kubernetes evicts it for one that outgrew its emptyDir; while it
	// is full the check gives back the copies the cache keeps, which nothing
	// else drops while the worker takes no new Run. The running Jobs go on,
	// each measure it judges reaches the worker's metrics, and /ready lists the check.
	folder := foldercheck.New(foldercheck.Config{Limit: cfg.FileDirLimitBytes}, foldersize.New(cfg.FileDir), observed, logger,
		foldercheck.WithKeptCopies(cache))
	lifecycleManager.Go(func() { folder.Run(ctx) })
	liveReg.AddDependencyProbe(string(pkgmodel.WorkerCheckFileFolder), time.Second, func(context.Context) error { return folder.Problem() })
	// The telemetry port takes the node telemetry of the live pods of the
	// worker's Jobs alone: a pod token proves which pod sends, checked with the
	// cluster's published keys, and the watch of the Jobs says whether the pod
	// is one of them. The node telemetry check says whether the worker can take
	// it. The check never keeps the worker from work, so /ready leaves it out.
	telemetry := telemetrysends.New(telemetrysends.Config{PortIsTried: cfg.JobNetworkPolicy}, clusterkeys.New(clientset), jobs, observed, logger)
	lifecycleManager.Go(func() { telemetry.Run(ctx) })
	// The start-up checks: the worker's Kubernetes permissions, continuo's
	// images, the warehouse logins it maps, its namespace's quota and, while
	// the install puts the Job network policy in its namespace, that policy,
	// each in check Jobs or calls of its own; the warehouse check builds in
	// the candidate schema of the tenant the worker's certificate names, and
	// the network policy check's Job tries the worker's file and telemetry
	// ports, at the addresses the Jobs reach them, and its status port, on its
	// own pod. Until
	// every one has passed at once the worker takes no work, and /ready names
	// the one that keeps it from work (checks.Blocker).
	startUp := startupchecks.New(startupchecks.Config{Namespace: cfg.Namespace,
		Objects: checks.Objects{IdentitySecret: cfg.IdentitySecret, RegistrationSecret: cfg.RegistrationSecret, PolicyConfigMap: cfg.PolicyConfigMap,
			SettingsConfigMap: cfg.SettingsConfigMap},
		JobCapacity: cfg.JobCapacity,
		Warehouse: checks.Warehouse{Engine: cfg.WarehouseEngine, WorkerID: cfg.WorkerID,
			Images: checks.Images{Worker: cfg.Image, ContinuoDbt: cfg.Rules.ContinuoDbt, Validation: cfg.ValidationImage}},
		Roles:         cfg.Rules.SecretRoles,
		NetworkPolicy: cfg.JobNetworkPolicy,
		Network: checks.Network{Image: cfg.Image, FileAddress: cfg.FileAddress(), TelemetryAddress: cfg.TelemetryAddress(),
			StatusAddress: net.JoinHostPort(cfg.PodIP, cfg.HTTPPort)}}, jobs, k8saccess.New(clientset, cfg.Namespace, cfg.WorkerID), secrets, logger,
		startupchecks.WithTelemetryPort(telemetry.PortTried))
	lifecycleManager.Go(func() { startUp.Run(ctx) })
	for _, c := range checks.StartUpChecks() {
		liveReg.AddDependencyProbe(string(c), time.Second, func(context.Context) error {
			if blocker, blocked := checks.Blocker(startUp.Board()); blocked && blocker.Check == c {
				return errors.New(blocker.Problem)
			}
			return nil
		})
	}
	// The connector notes each heartbeat's clock offset on gauge, and the owner
	// refuses every Run with clock_off while it is more than
	// workerprotocol.ClockOffsetLimit off, unless the customer paused the
	// worker, which it names instead.
	gauge := &clock.Gauge{}
	// The sweep that deletes the Jobs whose debugging window passed takes at
	// most a tenth of the client's rate limit, so the requests that start and
	// end attempts keep the rest.
	options := []attempts.Option{attempts.WithClock(gauge),
		attempts.WithRules(cfg.Rules), attempts.WithPolicy(policies), attempts.WithMaxJobSize(maxJobSize), attempts.WithPause(settings), attempts.WithRefusals(observed),
		attempts.WithLogCopies(copies), attempts.WithBucketCheck(copies), attempts.WithFileFolderCheck(folder), attempts.WithStartUpChecks(startUp),
		// The local record is written whatever LOG_LEVEL says: a company's
		// security tools read every line of it.
		attempts.WithRecord(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))}
	// Node telemetry export, off until the tenant sets an address: a queue in memory
	// between the owner and the address, so the export holds no attempt up.
	if to := cfg.NodeTelemetryExport; to.Endpoint != "" {
		receiver, err := otlpexport.New(to.Endpoint, to.HeadersDir)
		if err != nil {
			logger.Error("Failed to set up node telemetry export", "error", err)
			os.Exit(1)
		}
		export := spanexport.New(spanexport.Config{}, cfg.WarehouseEngine, receiver, observed, logger)
		lifecycleManager.Go(func() { export.Run(ctx) })
		options = append(options, attempts.WithSpanExport(export))
		logger.Info("Node telemetry export is on", "address", to.Endpoint)
	}
	owner := attempts.New(attempts.Config{JobTTL: cfg.JobTTL, CleanupRate: cfg.CleanupRate()}, jobs, logger, options...)
	if err := owner.Restore(ctx); err != nil {
		logger.Error("Failed to read the worker's Jobs", "error", err)
		os.Exit(1)
	}
	// The owner keeps the node telemetry of the attempts it follows, so the
	// telemetry port, bound above, answers once the owner knows them.
	go func() {
		if err := telemetryServer.Start(telemetry.Into(owner)); err != nil {
			logger.Error("Telemetry port error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(telemetryServer.Shutdown)

	// The connector keeps stamps up to date with the worker's identity: the key
	// every registration makes, for the tenant the certificate names.
	stamps := &stamp.Keyring{}
	conn := connector.New(connector.Config{
		WorkerID: cfg.WorkerID, Version: cfg.Version, JobCapacity: cfg.JobCapacity,
	}, grpccarrier.New(cfg.ExecutionControllerAddr, cfg.ExecutionControllerServerName, cfg.Proxy), secrets, secrets.Registration(), logger,
		connector.WithObserver(observed), connector.WithStatus(status), connector.WithAttempts(owner), connector.WithClock(gauge),
		connector.WithStamps(stamps), connector.WithPolicy(policies), connector.WithMaxJobSize(maxJobSize), connector.WithPause(settings), connector.WithBucketCheck(copies), connector.WithFileFolderCheck(folder),
		connector.WithStartUpChecks(startUp), connector.WithNodeTelemetryCheck(telemetry),
		connector.WithLogReads(logreads.New(bucket, logSpool, logger)))
	// The files the Jobs read and write move through the worker: the outputs
	// it holds until it hands them on live in its file folder, beside the
	// copies of the inputs that never change (cache, above).
	spool, err := diskfiles.NewSpool(filepath.Join(cfg.FileDir, filefolder.Outputs))
	if err != nil {
		logger.Error("Failed to prepare the output spool", "error", err)
		os.Exit(1)
	}
	buffers, err := diskfiles.NewBuffers(filepath.Join(cfg.FileDir, filefolder.Buffers), cfg.FileBufferBytes)
	if err != nil {
		logger.Error("Failed to prepare the input buffers", "error", err)
		os.Exit(1)
	}
	fileService := files.New(ctx, files.Config{Streams: cfg.FileStreams}, links, jobs, conn, cache, spool, buffers, stamps, logger,
		files.WithRefusals(observed))
	if err := fileService.PruneOutputs(ctx, jobs); err != nil {
		logger.Warn("Releasing the outputs of attempts whose Job is gone failed", "error", err)
	}
	go func() {
		if err := fileServer.Start(fileService); err != nil {
			logger.Error("File port error", "error", err)
		}
	}()
	lifecycleManager.RegisterShutdownHandler(fileServer.Shutdown)
	live := liveoutput.New(liveoutput.Config{}, jobs, conn, logger)
	numbers := livenumbers.New(ctx, conn, logger)
	lifecycleManager.Go(func() { owner.Run(ctx, fileService, fileService, live, numbers) })

	liveReg.RegisterWorker("connector")
	lifecycleManager.Go(func() {
		err := conn.Run(ctx)
		if errors.Is(err, context.Canceled) {
			err = nil
		}
		liveReg.WorkerExited("connector", err)
		if err != nil {
			logger.Error("Connector exited", "error", err)
		}
	})

	startup.Done()
	<-lifecycleManager.Done()
	logger.Info("worker component stopped")
}

// runStep runs the step a Job's pod names, and returns its exit code: 0 once
// it moved its files, wrote the warehouse check's SQL (check-sql) or found the
// pod limited as the Job network policy says (check-network), 1 when it
// failed, 2 for a step this binary does not know or arguments check-network
// cannot read, and 3 when check-network found nothing wrong but a telemetry
// port the pod cannot reach.
func runStep(step string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	files := stage.NewClient(stage.DefaultTiming, (&net.Dialer{}).DialContext)
	var err error
	switch step {
	case "stage-in":
		err = files.In(ctx, os.Stdout)
	case "stage-out":
		err = files.Out(ctx, os.Stdout)
	case "check-sql":
		err = stage.CheckSQL(os.Args[2:])
	case "check-network":
		// The step prints its own verdict as its last line, which the worker
		// reads as the container's termination message.
		return netcheck.Run(ctx, os.Args[2:], os.Getenv, netcheck.DefaultTiming, os.Stdout)
	default:
		_, _ = fmt.Fprintf(os.Stderr, "worker: unknown step %q; run with no argument, or as stage-in, stage-out, check-sql or check-network\n", step)
		return 2
	}
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "worker %s: %v\n", step, err)
		return 1
	}
	return 0
}

// kubernetesClient builds the worker's Kubernetes client, which sends at most
// qps requests a second and burst at once. With a QPS set, client-go gives
// every API group of the client one shared limit, so the limit holds for all
// the worker's requests together: pods, their logs, Secrets, ConfigMaps and
// quotas, Jobs and access reviews.
func kubernetesClient(qps, burst int) (kubernetes.Interface, error) {
	var restConfig *rest.Config
	var err error
	if path := os.Getenv("KUBECONFIG"); path != "" {
		restConfig, err = clientcmd.BuildConfigFromFlags("", path)
	} else {
		restConfig, err = rest.InClusterConfig()
		if err == nil {
			withoutProxy(restConfig)
		}
	}
	if err != nil {
		return nil, err
	}
	restConfig.QPS, restConfig.Burst = float32(qps), burst
	return kubernetes.NewForConfig(restConfig)
}

// withoutProxy makes c reach the API server without any proxy. HTTPS_PROXY names
// the way to execution-controller, outside the cluster, while the API server
// of the worker's own cluster is always reached directly, so a NO_PROXY that
// misses its address cannot send the worker's Kubernetes calls to the proxy.
func withoutProxy(c *rest.Config) {
	c.Proxy = func(*nethttp.Request) (*url.URL, error) { return nil, nil }
}
