package controller

import (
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
