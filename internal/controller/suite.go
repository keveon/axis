package controller

import (
	ctrl "sigs.k8s.io/controller-runtime"
)

// SetupWithManager registers all Axis domain controllers with manager.
func SetupWithManager(manager ctrl.Manager, options Options) error {
	recorder := manager.GetEventRecorderFor("axis-operator")
	reconcilers := []interface {
		SetupWithManager(ctrl.Manager) error
	}{
		&ProtocolReconciler{
			Client:   manager.GetClient(),
			Scheme:   manager.GetScheme(),
			Recorder: recorder,
			Options:  options,
		},
		&ParserReconciler{
			Client:   manager.GetClient(),
			Scheme:   manager.GetScheme(),
			Recorder: recorder,
			Options:  options,
		},
		&ReceiverReconciler{
			Client:   manager.GetClient(),
			Scheme:   manager.GetScheme(),
			Recorder: recorder,
			Options:  options,
		},
		&SinkReconciler{
			Client:   manager.GetClient(),
			Scheme:   manager.GetScheme(),
			Recorder: recorder,
			Options:  options,
		},
	}
	for _, reconciler := range reconcilers {
		if err := reconciler.SetupWithManager(manager); err != nil {
			return err
		}
	}
	return nil
}
