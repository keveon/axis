package main

import (
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	axiscontroller "github.com/keveon/axis/internal/controller"
)

var version = "dev"

func main() {
	var metricsAddress string
	var probeAddress string
	var enableLeaderElection bool
	flag.StringVar(&metricsAddress, "metrics-bind-address", ":8080", "address for the metrics server; 0 disables it")
	flag.StringVar(&probeAddress, "health-probe-bind-address", ":8081", "address for health and readiness probes; 0 disables it")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "enable leader election")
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
	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up health check: %v\n", err)
		os.Exit(1)
	}
	if err := manager.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		fmt.Fprintf(os.Stderr, "unable to set up readiness check: %v\n", err)
		os.Exit(1)
	}

	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		fmt.Fprintf(os.Stderr, "problem running manager: %v\n", err)
		os.Exit(1)
	}
}
