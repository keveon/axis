package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// Protocol conditions.
const (
	ProtocolRulesValidCondition  = "RulesValid"
	ProtocolHeaderValidCondition = "HeaderValid"
	ProtocolDeployedCondition    = "Deployed"

	ProtocolRulesValidReason   = "RulesValid"
	ProtocolRulesInvalidReason = "RulesInvalid"

	ProtocolHeaderValidReason   = "HeaderValid"
	ProtocolHeaderInvalidReason = "HeaderInvalid"

	ProtocolDeployedReason      = "Deployed"
	ProtocolDeployFailedReason  = "DeployFailed"
	ProtocolDeploySkippedReason = "DeploySkipped"

	ProtocolCoreNotAvailableReason = "CoreNotAvailable"
)

// ProtocolReconciler validates a Protocol's header and rules and deploys its
// core process.
type ProtocolReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	Options  Options
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols,verbs=get;list;watch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols/finalizers,verbs=update

// Reconcile validates the Protocol and keeps its core process Deployment and
// Service in sync with the spec.
func (reconciler *ProtocolReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("protocol", request.NamespacedName)
	var protocol axisv1alpha1.Protocol
	if err := reconciler.Get(ctx, request.NamespacedName, &protocol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := protocol.DeepCopy().Status
	status.ObservedGeneration = protocol.Generation
	status.ServiceName = protocol.Name
	builder := newConditionBuilder(protocol.Generation, status.Conditions)

	rulesValid := true
	if _, err := identify.CompileProtocolRules(&protocol); err != nil {
		rulesValid = false
		builder.set(ProtocolRulesValidCondition, metav1.ConditionFalse, ProtocolRulesInvalidReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&protocol, corev1.EventTypeWarning, ProtocolRulesInvalidReason, "%s", err.Error())
	} else {
		builder.set(ProtocolRulesValidCondition, metav1.ConditionTrue, ProtocolRulesValidReason, "all identification rules compiled")
	}

	headerValid := true
	if _, err := identify.CompileHeader(&protocol); err != nil {
		headerValid = false
		builder.set(ProtocolHeaderValidCondition, metav1.ConditionFalse, ProtocolHeaderInvalidReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&protocol, corev1.EventTypeWarning, ProtocolHeaderInvalidReason, "%s", err.Error())
	} else {
		builder.set(ProtocolHeaderValidCondition, metav1.ConditionTrue, ProtocolHeaderValidReason, "frame header declaration compiled")
	}

	if !rulesValid || !headerValid {
		if err := reconciler.deleteCore(ctx, &protocol); err != nil {
			return ctrl.Result{}, err
		}
		builder.set(ProtocolDeployedCondition, metav1.ConditionFalse, ProtocolDeploySkippedReason,
			"core process is not deployed while the Protocol is invalid")
		builder.setCondition(readyCondition(builder.conditions, protocol.Generation, "protocol configuration is invalid"))
		return reconciler.finish(ctx, &protocol, status, builder, nil)
	}

	if err := reconciler.deployCore(ctx, &protocol); err != nil {
		logger.Error(err, "deploy core process")
		builder.set(ProtocolDeployedCondition, metav1.ConditionFalse, ProtocolDeployFailedReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&protocol, corev1.EventTypeWarning, ProtocolDeployFailedReason, "%s", err.Error())
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ProtocolDeployFailedReason,
			Message:            err.Error(),
			ObservedGeneration: protocol.Generation,
		})
		return reconciler.finish(ctx, &protocol, status, builder, err)
	}
	builder.set(ProtocolDeployedCondition, metav1.ConditionTrue, ProtocolDeployedReason,
		"core process Deployment and Service are up to date")

	if coreAvailable(ctx, reconciler, &protocol) {
		builder.setCondition(readyCondition(builder.conditions, protocol.Generation, "core process is available"))
	} else {
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ProtocolCoreNotAvailableReason,
			Message:            "core process Deployment has no available replicas",
			ObservedGeneration: protocol.Generation,
		})
	}
	logger.Info("reconciled Protocol")
	return reconciler.finish(ctx, &protocol, status, builder, nil)
}

// finish stores the conditions and returns the result, preferring a status
// patch error over the reconcile error when both fail.
func (reconciler *ProtocolReconciler) finish(
	ctx context.Context,
	protocol *axisv1alpha1.Protocol,
	status axisv1alpha1.ProtocolStatus,
	builder *conditionBuilder,
	reconcileErr error,
) (ctrl.Result, error) {
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, protocol, status); err != nil {
		if reconcileErr != nil {
			return ctrl.Result{}, fmt.Errorf("patch Protocol status: %v (reconcile error: %w)", err, reconcileErr)
		}
		return ctrl.Result{}, fmt.Errorf("patch Protocol status: %w", err)
	}
	return ctrl.Result{}, reconcileErr
}

// coreAvailable reports whether the core process Deployment has at least one
// available replica.
func coreAvailable(ctx context.Context, reconciler *ProtocolReconciler, protocol *axisv1alpha1.Protocol) bool {
	var deployment appsv1.Deployment
	key := client.ObjectKey{Namespace: protocol.Namespace, Name: protocolCoreDeploymentName(protocol.Name)}
	if err := reconciler.Get(ctx, key, &deployment); err != nil {
		return false
	}
	return deployment.Status.AvailableReplicas > 0
}

func (reconciler *ProtocolReconciler) deployCore(ctx context.Context, protocol *axisv1alpha1.Protocol) error {
	service := protocolCoreService(protocol)
	if err := setControllerOwner(protocol, service, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Service owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, service); err != nil {
		return fmt.Errorf("apply Service: %w", err)
	}

	deployment := protocolCoreDeployment(protocol, reconciler.Options)
	if err := setControllerOwner(protocol, deployment, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Deployment owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, deployment); err != nil {
		return fmt.Errorf("apply Deployment: %w", err)
	}
	return nil
}

func (reconciler *ProtocolReconciler) deleteCore(ctx context.Context, protocol *axisv1alpha1.Protocol) error {
	objects := []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
			Namespace: protocol.Namespace, Name: protocolCoreDeploymentName(protocol.Name),
		}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Namespace: protocol.Namespace, Name: protocol.Name,
		}},
	}
	for _, object := range objects {
		if err := reconciler.Delete(ctx, object); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
		}
	}
	return nil
}

func (reconciler *ProtocolReconciler) patchStatus(
	ctx context.Context,
	protocol *axisv1alpha1.Protocol,
	status axisv1alpha1.ProtocolStatus,
) error {
	if statusEqual(protocol.Status, status) {
		return nil
	}
	desired := protocol.DeepCopy()
	desired.Status = status
	return reconciler.Status().Patch(ctx, desired, client.MergeFrom(protocol))
}

// SetupWithManager registers the Protocol controller with manager.
func (reconciler *ProtocolReconciler) SetupWithManager(manager ctrl.Manager) error {
	if reconciler.Recorder == nil {
		reconciler.Recorder = manager.GetEventRecorderFor("protocol-controller")
	}
	return ctrl.NewControllerManagedBy(manager).
		Named("protocol-controller").
		For(&axisv1alpha1.Protocol{}, builder.WithPredicates(generationChangedPredicate())).
		Watches(
			&appsv1.Deployment{},
			handler.EnqueueRequestForOwner(
				manager.GetScheme(),
				manager.GetClient().RESTMapper(),
				&axisv1alpha1.Protocol{},
			),
			builder.WithPredicates(deploymentStatusChangedPredicate()),
		).
		Complete(reconciler)
}

func generationChangedPredicate() predicate.Predicate {
	return predicate.GenerationChangedPredicate{}
}

// deploymentStatusChangedPredicate enqueues the owner only when a Deployment's
// status changes. Without it, the Deployment apply itself would re-trigger the
// Protocol reconcile in a loop.
func deploymentStatusChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event event.CreateEvent) bool { return true },
		UpdateFunc: func(event event.UpdateEvent) bool {
			return event.ObjectNew != nil && statusChanged(event.ObjectOld, event.ObjectNew)
		},
		DeleteFunc:  func(event event.DeleteEvent) bool { return true },
		GenericFunc: func(event event.GenericEvent) bool { return false },
	}
}

func statusChanged(oldObject client.Object, newObject client.Object) bool {
	oldDeployment, oldOk := oldObject.(*appsv1.Deployment)
	newDeployment, newOk := newObject.(*appsv1.Deployment)
	if !oldOk || !newOk {
		return true
	}
	return !statusEqual(oldDeployment.Status, newDeployment.Status)
}
