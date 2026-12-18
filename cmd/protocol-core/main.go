// Command protocol-core is the Protocol core process: it pre-parses the
// frame header declared by its Protocol object, asks the registered Parsers'
// Detectors, selects a Parser by priority and hands the device connection to
// its Codec. It contains no protocol-specific parsing.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/deadletter"
	"github.com/keveon/axis/internal/protocolcore"
)

var version = "dev"

// Environment variables the Operator injects (design 2.3). NATS variables
// exist for the JetStream dead-letter sink that arrives in step 6.
const (
	envPort               = "AXIS_PORT"
	envProtocolName       = "AXIS_PROTOCOL_NAME"
	envNamespace          = "AXIS_NAMESPACE"
	envHeaderTimeout      = "AXIS_HEADER_TIMEOUT"
	envDialTimeout        = "AXIS_DIAL_TIMEOUT"
	envIdleTimeout        = "AXIS_IDLE_TIMEOUT"
	envDeadLetterQueue    = "AXIS_DEADLETTER_QUEUE"
	envDeadLetterMaxBytes = "AXIS_DEADLETTER_MAX_BYTES"
)

func main() {
	var metricsAddress string
	var probeAddress string
	flag.StringVar(&metricsAddress, "metrics-bind-address", ":8080", "address for the metrics server; 0 disables it")
	flag.StringVar(&probeAddress, "health-probe-bind-address", ":8081", "address for health and readiness probes; 0 disables it")
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zap.Options{})))
	logger := ctrl.Log.WithName("protocol-core")

	config, err := loadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration: %v\n", err)
		os.Exit(1)
	}
	logger.Info("starting protocol core", "version", version, "protocol", config.Protocol, "namespace", config.Namespace)

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		fmt.Fprintf(os.Stderr, "unable to add Kubernetes scheme: %v\n", err)
		os.Exit(1)
	}
	if err := axisv1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintf(os.Stderr, "unable to add Axis scheme: %v\n", err)
		os.Exit(1)
	}

	// The core process only ever reads its own Protocol, so the cache is
	// restricted to that namespace.
	manager, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddress},
		HealthProbeBindAddress: probeAddress,
		Cache: cache.Options{
			Scheme: scheme,
			DefaultNamespaces: map[string]cache.Config{
				config.Namespace: {},
			},
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "unable to start manager: %v\n", err)
		os.Exit(1)
	}

	// The manager's metrics server exposes the controller-runtime global
	// registry, so metrics registered there are served on /metrics.
	metrics := protocolcore.NewMetrics(metrics.Registry)
	deadLetters := deadletter.NewQueue(config.DeadLetterQueue, deadletter.LogSink{Logger: logger})
	watcher := protocolcore.NewProtocolWatcher(manager.GetCache(), config.Namespace, config.Protocol)
	server := protocolcore.NewServer(config.Config, watcher, deadLetters, metrics, logger)
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.Port))
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen on %d: %v\n", config.Port, err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := manager.Add(watcher); err != nil {
		fmt.Fprintf(os.Stderr, "unable to add Protocol watcher: %v\n", err)
		os.Exit(1)
	}
	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up health check: %v\n", err)
		os.Exit(1)
	}
	// Ready once the Protocol has been loaded once (design 9.3). Parsers
	// need not be registered and NATS need not be reachable.
	if err := manager.AddReadyzCheck("readyz", func(*http.Request) error {
		if !watcher.Synced() {
			return errors.New("Protocol not loaded yet")
		}
		return nil
	}); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up readiness check: %v\n", err)
		os.Exit(1)
	}

	deadLetters.Start(ctx)
	go func() {
		if err := server.Serve(ctx, listener); err != nil {
			logger.Error(err, "server stopped")
			stop()
		}
	}()
	logger.Info("listening", "address", listener.Addr().String())

	if err := manager.Start(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "problem running manager: %v\n", err)
		os.Exit(1)
	}
	_ = listener.Close()
	deadLetters.Stop()
}

type runtimeConfig struct {
	protocolcore.Config
	Port            int
	DeadLetterQueue int
}

func loadConfig() (*runtimeConfig, error) {
	config := &runtimeConfig{}
	var err error
	if config.Protocol = os.Getenv(envProtocolName); config.Protocol == "" {
		return nil, fmt.Errorf("%s is empty", envProtocolName)
	}
	if config.Namespace = os.Getenv(envNamespace); config.Namespace == "" {
		return nil, fmt.Errorf("%s is empty", envNamespace)
	}
	if config.Port, err = envInt(envPort, 9000); err != nil {
		return nil, err
	}
	if config.HeaderTimeout, err = envDuration(envHeaderTimeout, 5*time.Second); err != nil {
		return nil, err
	}
	if config.DialTimeout, err = envDuration(envDialTimeout, 3*time.Second); err != nil {
		return nil, err
	}
	if config.IdleTimeout, err = envDuration(envIdleTimeout, 300*time.Second); err != nil {
		return nil, err
	}
	if config.MaxRecordBytes, err = envInt(envDeadLetterMaxBytes, deadletter.DefaultMaxBytes); err != nil {
		return nil, err
	}
	if config.DeadLetterQueue, err = envInt(envDeadLetterQueue, deadletter.DefaultQueueCapacity); err != nil {
		return nil, err
	}
	return config, nil
}

func envInt(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return parsed, nil
}

func envDuration(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return parsed, nil
}
