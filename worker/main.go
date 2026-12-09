// worker is the component that runs continuo's Jobs where the data lives. It
// opens one connection to execution-controller, with mutual TLS: it registers
// with its registration token when it has no usable certificate, keeps its
// key and certificate in its identity Secret, says Hello, exchanges
// heartbeats, reports its clock offset, and connects again with a growing
// wait when the connection ends. It tunnels through the proxy HTTPS_PROXY
// names, and when a proxy opens the traffic it says so in its log and on
// /status. Its own metrics are served on METRICS_PORT.
package main

import (
	"context"
	"errors"
	"log/slog"
	nethttp "net/http"
	"net/url"
	"os"
	"strings"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/lifecycle"
	"github.com/carolsimone/continuo/pkg/liveness"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/adapters/grpccarrier"
	"github.com/carolsimone/continuo/worker/adapters/http"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/adapters/k8ssecrets"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/connector"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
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

	// The worker reads and writes only its own two Secrets, by name, in its
	// own namespace: KUBECONFIG when set (local development), otherwise the
	// pod's ServiceAccount, reaching its own cluster's API server directly
	// whatever HTTPS_PROXY says.
	clientset, err := kubernetesClient()
	if err != nil {
		logger.Error("Failed to build the Kubernetes client", "error", err)
		os.Exit(1)
	}
	secrets := k8ssecrets.New(clientset, cfg.Namespace, cfg.IdentitySecret, cfg.RegistrationSecret)

	// The worker's Jobs: it watches them and their pods, finds the ones it
	// created before a restart by their labels and notes, and follows each
	// attempt to its sealed exit record.
	jobs := k8sjobs.New(clientset, k8sjobs.Settings{Namespace: cfg.Namespace, WorkerID: cfg.WorkerID,
		JobServiceAccount: cfg.JobServiceAccount, JobTTL: cfg.JobTTL})
	if err := jobs.Watch(ctx); err != nil {
		logger.Error("Failed to watch the worker's Jobs", "error", err)
		os.Exit(1)
	}
	// The connector notes each heartbeat's clock offset on gauge, and the owner
	// refuses every Run with clock_off while it is more than
	// workerprotocol.ClockOffsetLimit off.
	gauge := &clock.Gauge{}
	owner := attempts.New(attempts.Config{JobTTL: cfg.JobTTL}, jobs, logger, attempts.WithClock(gauge))
	if err := owner.Restore(ctx); err != nil {
		logger.Error("Failed to read the worker's Jobs", "error", err)
		os.Exit(1)
	}

	conn := connector.New(connector.Config{
		WorkerID: cfg.WorkerID, Version: cfg.Version, JobCapacity: cfg.JobCapacity,
	}, grpccarrier.New(cfg.ExecutionControllerAddr, cfg.ExecutionControllerServerName, cfg.Proxy), secrets, secrets.Registration(), logger,
		connector.WithObserver(workermetrics.New(metricsReg)), connector.WithStatus(status), connector.WithAttempts(owner), connector.WithClock(gauge))
	lifecycleManager.Go(func() { owner.Run(ctx, conn) })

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

func kubernetesClient() (kubernetes.Interface, error) {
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
	return kubernetes.NewForConfig(restConfig)
}

// withoutProxy makes c reach the API server without any proxy. HTTPS_PROXY names
// the way to execution-controller, outside the cluster, while the API server
// of the worker's own cluster is always reached directly, so a NO_PROXY that
// misses its address cannot send the worker's Kubernetes calls to the proxy.
func withoutProxy(c *rest.Config) {
	c.Proxy = func(*nethttp.Request) (*url.URL, error) { return nil, nil }
}
