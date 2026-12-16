package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/jackc/pgx/v5/pgxpool"
	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	axiscontroller "github.com/keveon/axis/internal/controller"
	"github.com/keveon/axis/internal/event"
)

var version = "dev"

func main() {
	var metricsAddress string
	var probeAddress string
	var enableLeaderElection bool
	var enableSinks bool
	var sinkOutboxDSNFile string
	var sinkOutboxDSN string
	var eventSystemURL string
	flag.StringVar(&metricsAddress, "metrics-bind-address", ":8080", "address for the metrics server; 0 disables it")
	flag.StringVar(&probeAddress, "health-probe-bind-address", ":8081", "address for health and readiness probes; 0 disables it")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "enable leader election")
	flag.BoolVar(&enableSinks, "enable-sinks", false, "enable PostgreSQL sink consumers and outbox relay")
	flag.StringVar(&sinkOutboxDSNFile, "sink-outbox-dsn-file", "", "path to a file containing the PostgreSQL DSN used to initialize the outbox schema and relay")
	flag.StringVar(&sinkOutboxDSN, "sink-outbox-dsn", "", "PostgreSQL DSN used to initialize the outbox schema and relay; prefer --sink-outbox-dsn-file to avoid exposing credentials in process arguments")
	flag.StringVar(&eventSystemURL, "event-system-url", "", "NATS JetStream server URL; empty uses the in-memory event system")
	options := zap.Options{}
	options.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&options)))
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		fmt.Fprintf(os.Stderr, "unable to add Kubernetes scheme: %v\n", err)
		os.Exit(1)
	}
	if err := axisv1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintf(os.Stderr, "unable to add Axis scheme: %v\n", err)
		os.Exit(1)
	}

	manager, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsAddress,
		},
		HealthProbeBindAddress: probeAddress,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "axis-operator.axis.keveon.com",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "unable to start manager: %v\n", err)
		os.Exit(1)
	}

	if err := axiscontroller.SetupWithManager(manager); err != nil {
		fmt.Fprintf(os.Stderr, "unable to create controllers: %v\n", err)
		os.Exit(1)
	}
	managerCtx := ctrl.SetupSignalHandler()
	if enableSinks {
		var eventSystem event.System = event.NewMemorySystem()
		if eventSystemURL != "" {
			jetStreamSystem, err := event.NewJetStreamSystem(managerCtx, []string{eventSystemURL}, nil)
			if err != nil {
				fmt.Fprintf(os.Stderr, "unable to connect event system: %v\n", err)
				os.Exit(1)
			}
			defer jetStreamSystem.Close()
			eventSystem = jetStreamSystem
		}
		outboxDSN, err := resolveOutboxDSN(sinkOutboxDSNFile, sinkOutboxDSN)
		if err != nil {
			fmt.Fprintf(os.Stderr, "unable to resolve outbox DSN: %v\n", err)
			os.Exit(1)
		}
		outboxPool, err := pgxpool.New(managerCtx, outboxDSN)
		if err != nil {
			fmt.Fprintf(os.Stderr, "unable to create outbox pool: %v\n", err)
			os.Exit(1)
		}
		outbox := event.NewPgxOutboxStore(outboxPool)
		if err := outbox.EnsureSchema(managerCtx); err != nil {
			fmt.Fprintf(os.Stderr, "unable to initialize outbox schema: %v\n", err)
			os.Exit(1)
		}
		deliveryMetrics, err := axiscontroller.AddSinkRuntime(manager, eventSystem, outbox)
		if err != nil {
			fmt.Fprintf(os.Stderr, "unable to add sink runtime: %v\n", err)
			os.Exit(1)
		}
		relay := &event.Relay{Store: outbox, System: eventSystem, Metrics: deliveryMetrics}
		if err := manager.Add(relay); err != nil {
			fmt.Fprintf(os.Stderr, "unable to add outbox relay: %v\n", err)
			os.Exit(1)
		}
	}
	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up health check: %v\n", err)
		os.Exit(1)
	}
	if err := manager.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up readiness check: %v\n", err)
		os.Exit(1)
	}

	if err := manager.Start(managerCtx); err != nil {
		fmt.Fprintf(os.Stderr, "problem running manager: %v\n", err)
		os.Exit(1)
	}
}

// resolveOutboxDSN reads the outbox DSN from a file when configured so that
// credentials never appear in process arguments or container status.
func resolveOutboxDSN(path string, fallback string) (string, error) {
	if path == "" {
		if fallback == "" {
			return "", fmt.Errorf("either --sink-outbox-dsn-file or --sink-outbox-dsn is required when --enable-sinks is set")
		}
		return fallback, nil
	}
	if fallback != "" {
		return "", fmt.Errorf("--sink-outbox-dsn-file and --sink-outbox-dsn are mutually exclusive")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read outbox DSN file: %w", err)
	}
	dsn := strings.TrimSpace(string(content))
	if dsn == "" {
		return "", fmt.Errorf("outbox DSN file %s is empty", path)
	}
	return dsn, nil
}
