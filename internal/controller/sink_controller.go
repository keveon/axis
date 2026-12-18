package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

// Sink conditions.
const (
	SinkTargetResolvedCondition = "TargetResolved"
	SinkRunningCondition        = "Running"

	SinkTargetResolvedReason = "TargetResolved"
	SinkSecretNotFoundReason = "SecretNotFound"

	SinkRunningReason       = "Running"
	SinkStartingReason      = "SinkStarting"
	SinkRuntimeFailedReason = "SinkRuntimeFailed"

	SinkTypeNotImplementedReason = "SinkTypeNotImplemented"
	SinkNotDeployedReason        = "NotDeployed"
)

// SinkReconciler validates a Sink and deploys its workload for the types that
// are implemented.
type SinkReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	Options  Options
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=sinks,verbs=get;list;watch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=sinks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=sinks/finalizers,verbs=update

// Reconcile validates the Sink and keeps its workload in sync with the spec.
func (reconciler *SinkReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("sink", request.NamespacedName)
	var sink axisv1alpha1.Sink
	if err := reconciler.Get(ctx, request.NamespacedName, &sink); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := sink.DeepCopy().Status
	status.ObservedGeneration = sink.Generation
	builder := newConditionBuilder(sink.Generation, status.Conditions)

	if !implementedSinkType(sink.Spec.Type) {
		if deleteErr := reconciler.deleteWorkload(ctx, &sink); deleteErr != nil {
			return ctrl.Result{}, deleteErr
		}
		builder.set(SinkTargetResolvedCondition, metav1.ConditionFalse, SinkTypeNotImplementedReason,
			"sink type %s is not implemented", sink.Spec.Type)
		builder.set(SinkRunningCondition, metav1.ConditionFalse, SinkTypeNotImplementedReason,
			"no workload runs for sink type %s", sink.Spec.Type)
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             SinkTypeNotImplementedReason,
			Message:            fmt.Sprintf("sink type %s is not implemented", sink.Spec.Type),
			ObservedGeneration: sink.Generation,
		})
		return reconciler.finish(ctx, &sink, status, builder, nil)
	}

	if err := reconciler.resolveTarget(ctx, &sink, builder); err != nil {
		return ctrl.Result{}, err
	}
	targetResolved := builder.trueCondition(SinkTargetResolvedCondition)

	if !targetResolved {
		if deleteErr := reconciler.deleteWorkload(ctx, &sink); deleteErr != nil {
			return ctrl.Result{}, deleteErr
		}
		builder.set(SinkRunningCondition, metav1.ConditionFalse, SinkNotDeployedReason,
			"Sink is not deployed while its target cannot be resolved")
		builder.setCondition(readyCondition(builder.conditions, sink.Generation, "sink configuration is invalid"))
		return reconciler.finish(ctx, &sink, status, builder, nil)
	}

	if err := reconciler.deployWorkload(ctx, &sink); err != nil {
		logger.Error(err, "deploy Sink")
		builder.set(SinkRunningCondition, metav1.ConditionFalse, SinkRuntimeFailedReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&sink, corev1.EventTypeWarning, SinkRuntimeFailedReason, "%s", err.Error())
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             SinkRuntimeFailedReason,
			Message:            err.Error(),
			ObservedGeneration: sink.Generation,
		})
		return reconciler.finish(ctx, &sink, status, builder, err)
	}

	switch replicas := availableReplicas(ctx, reconciler.Client, sink.Namespace, sink.Name); {
	case replicas > 0:
		builder.set(SinkRunningCondition, metav1.ConditionTrue, SinkRunningReason,
			"%d replica(s) available", replicas)
		builder.setCondition(readyCondition(builder.conditions, sink.Generation, "sink is running"))
	default:
		builder.set(SinkRunningCondition, metav1.ConditionFalse, SinkStartingReason,
			"Sink Deployment has no available replicas yet")
		builder.setCondition(readyCondition(builder.conditions, sink.Generation, "sink is starting"))
	}
	logger.Info("reconciled Sink")
	return reconciler.finish(ctx, &sink, status, builder, nil)
}

func implementedSinkType(sinkType axisv1alpha1.SinkType) bool {
	return sinkType == axisv1alpha1.SinkTypePostgreSQL
}

// resolveTarget checks that the referenced Secret exists, if any.
func (reconciler *SinkReconciler) resolveTarget(
	ctx context.Context,
	sink *axisv1alpha1.Sink,
	builder *conditionBuilder,
) error {
	secretRef := sinkSecretRef(&sink.Spec)
	if secretRef == nil {
		builder.set(SinkTargetResolvedCondition, metav1.ConditionTrue, SinkTargetResolvedReason,
			"no Secret referenced")
		return nil
	}
	namespace := sink.Namespace
	if secretRef.Namespace != nil {
		namespace = *secretRef.Namespace
	}
	key := types.NamespacedName{Namespace: namespace, Name: secretRef.Name}
	var secret corev1.Secret
	err := reconciler.Get(ctx, key, &secret)
	switch {
	case err == nil:
		builder.set(SinkTargetResolvedCondition, metav1.ConditionTrue, SinkTargetResolvedReason,
			"Secret %s resolved", key)
	case apierrors.IsNotFound(err):
		builder.set(SinkTargetResolvedCondition, metav1.ConditionFalse, SinkSecretNotFoundReason,
			"Secret %s not found", key)
	default:
		return fmt.Errorf("get Secret %s: %w", key, err)
	}
	return nil
}

func sinkSecretRef(spec *axisv1alpha1.SinkSpec) *axisv1alpha1.ObjectReference {
	switch spec.Type {
	case axisv1alpha1.SinkTypePostgreSQL:
		if spec.PostgreSQL == nil {
			return nil
		}
		return spec.PostgreSQL.SecretRef
	case axisv1alpha1.SinkTypeMySQL:
		if spec.MySQL == nil {
			return nil
		}
		return &spec.MySQL.SecretRef
	case axisv1alpha1.SinkTypeHTTP:
		if spec.HTTP == nil {
			return nil
		}
		return spec.HTTP.SecretRef
	case axisv1alpha1.SinkTypeNATS:
		if spec.NATS == nil {
			return nil
		}
		return spec.NATS.SecretRef
	default:
		return nil
	}
}

// finish stores the conditions and returns the result, preferring a status
// patch error over the reconcile error when both fail.
func (reconciler *SinkReconciler) finish(
	ctx context.Context,
	sink *axisv1alpha1.Sink,
	status axisv1alpha1.SinkStatus,
	builder *conditionBuilder,
	reconcileErr error,
) (ctrl.Result, error) {
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, sink, status); err != nil {
		if reconcileErr != nil {
			return ctrl.Result{}, fmt.Errorf("patch Sink status: %v (reconcile error: %w)", err, reconcileErr)
		}
		return ctrl.Result{}, fmt.Errorf("patch Sink status: %w", err)
	}
	return ctrl.Result{}, reconcileErr
}

func (reconciler *SinkReconciler) deployWorkload(ctx context.Context, sink *axisv1alpha1.Sink) error {
	serviceAccount := sinkServiceAccount(sink)
	if err := setControllerOwner(sink, serviceAccount, reconciler.Scheme); err != nil {
		return fmt.Errorf("set ServiceAccount owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, serviceAccount); err != nil {
		return fmt.Errorf("apply ServiceAccount: %w", err)
	}

	role := sinkRole(sink)
	if err := setControllerOwner(sink, role, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Role owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, role); err != nil {
		return fmt.Errorf("apply Role: %w", err)
	}

	roleBinding := sinkRoleBinding(sink)
	if err := setControllerOwner(sink, roleBinding, reconciler.Scheme); err != nil {
		return fmt.Errorf("set RoleBinding owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, roleBinding); err != nil {
		return fmt.Errorf("apply RoleBinding: %w", err)
	}

	deployment := sinkDeployment(sink, reconciler.Options)
	if err := setControllerOwner(sink, deployment, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Deployment owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, deployment); err != nil {
		return fmt.Errorf("apply Deployment: %w", err)
	}
	return nil
}

func (reconciler *SinkReconciler) deleteWorkload(ctx context.Context, sink *axisv1alpha1.Sink) error {
	objects := []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: sink.Namespace, Name: sink.Name}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: sink.Namespace, Name: sink.Name}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: sink.Namespace, Name: sink.Name}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: sink.Namespace, Name: sink.Name}},
	}
	for _, object := range objects {
		if err := reconciler.Delete(ctx, object); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
		}
	}
	return nil
}

func (reconciler *SinkReconciler) patchStatus(
	ctx context.Context,
	sink *axisv1alpha1.Sink,
	status axisv1alpha1.SinkStatus,
) error {
	if statusEqual(sink.Status, status) {
		return nil
	}
	desired := sink.DeepCopy()
	desired.Status = status
	return reconciler.Status().Patch(ctx, desired, client.MergeFrom(sink))
}

// SetupWithManager registers the Sink controller with manager.
func (reconciler *SinkReconciler) SetupWithManager(manager ctrl.Manager) error {
	if reconciler.Recorder == nil {
		reconciler.Recorder = manager.GetEventRecorderFor("sink-controller")
	}
	return ctrl.NewControllerManagedBy(manager).
		Named("sink-controller").
		For(&axisv1alpha1.Sink{}, builder.WithPredicates(generationChangedPredicate())).
		Watches(
			&appsv1.Deployment{},
			handler.EnqueueRequestForOwner(
				manager.GetScheme(),
				manager.GetClient().RESTMapper(),
				&axisv1alpha1.Sink{},
			),
			builder.WithPredicates(deploymentStatusChangedPredicate()),
		).
		Watches(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(reconciler.sinksReferencingSecret),
		).
		Complete(reconciler)
}

// sinksReferencingSecret maps a Secret event to the Sinks in the same
// namespace that reference it.
func (reconciler *SinkReconciler) sinksReferencingSecret(
	ctx context.Context,
	secret client.Object,
) []reconcile.Request {
	var sinks axisv1alpha1.SinkList
	if err := reconciler.List(ctx, &sinks, client.InNamespace(secret.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, sink := range sinks.Items {
		reference := sinkSecretRef(&sink.Spec)
		if reference == nil || reference.Name != secret.GetName() {
			continue
		}
		if reference.Namespace != nil && *reference.Namespace != secret.GetNamespace() {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&sink)})
	}
	return requests
}
