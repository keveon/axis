package controller

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/keveon/axis/internal/event"
	"github.com/keveon/axis/internal/sink"
	ctrl "sigs.k8s.io/controller-runtime"
)

// SetupWithManager registers all Axis domain controllers with manager.
func SetupWithManager(manager ctrl.Manager) error {
	if err := (&ProtocolReconciler{
		Client: manager.GetClient(),
		Scheme: manager.GetScheme(),
	}).SetupWithManager(manager); err != nil {
		return err
	}
	return (&PipelineReconciler{
		Client: manager.GetClient(),
		Scheme: manager.GetScheme(),
	}).SetupWithManager(manager)
}

// AddSinkRuntime optionally starts PostgreSQL sink consumers and relay.
func AddSinkRuntime(
	manager ctrl.Manager,
	eventSystem event.System,
	outbox event.OutboxStore,
) (*event.Metrics, error) {
	deliveryMetrics := event.NewMetrics(metrics.Registry)
	if err := manager.Add(&SinkRuntime{
		Client:       manager.GetClient(),
		EventSystem:  eventSystem,
		Outbox:       outbox,
		SecretReader: sink.NewClientSecretReader(manager.GetClient()),
		Recorder:     manager.GetEventRecorderFor("sink-runtime"),
		Metrics:      deliveryMetrics,
	}); err != nil {
		return nil, err
	}
	return deliveryMetrics, nil
}
