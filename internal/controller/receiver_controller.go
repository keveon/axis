package controller

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// Receiver conditions.
const (
	ReceiverProtocolResolvedCondition    = "ProtocolResolved"
	ReceiverDispatcherAvailableCondition = "DispatcherAvailable"
	ReceiverDeployedCondition            = "Deployed"

	ReceiverNotRequiredReason      = "NotRequired"
	ReceiverProtocolResolvedReason = "ProtocolResolved"
	ReceiverProtocolNotFoundReason = "ProtocolNotFound"
	ReceiverProtocolInvalidReason  = "ProtocolInvalid"

	ReceiverDispatcherAvailableReason   = "DispatcherAvailable"
	ReceiverDispatcherUnavailableReason = "DispatcherUnavailable"

	ReceiverDeployedReason      = "Deployed"
	ReceiverDeployFailedReason  = "DeployFailed"
	ReceiverDeploySkippedReason = "DeploySkipped"

	ReceiverNotAvailableReason = "ReceiverNotAvailable"
)

// ReceiverReconciler resolves a Receiver's upstream and deploys its workload.
type ReceiverReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	Options  Options
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=receivers,verbs=get;list;watch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=receivers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=receivers/finalizers,verbs=update

// Reconcile resolves the Receiver's upstream and keeps its Deployment and
// Service in sync with the spec.
func (reconciler *ReceiverReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("receiver", request.NamespacedName)
	var receiver axisv1alpha1.Receiver
	if err := reconciler.Get(ctx, request.NamespacedName, &receiver); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := receiver.DeepCopy().Status
	status.ObservedGeneration = receiver.Generation
	builder := newConditionBuilder(receiver.Generation, status.Conditions)

	upstream, resolved := reconciler.resolveUpstream(ctx, &receiver, builder)
	if !resolved {
		if deleteErr := reconciler.deleteWorkload(ctx, &receiver); deleteErr != nil {
			return ctrl.Result{}, deleteErr
		}
		builder.set(ReceiverDeployedCondition, metav1.ConditionFalse, ReceiverDeploySkippedReason,
			"Receiver is not deployed while its upstream cannot be resolved")
		builder.setCondition(readyCondition(builder.conditions, receiver.Generation, "receiver configuration is invalid"))
		return reconciler.finish(ctx, &receiver, status, builder, nil)
	}

	if err := reconciler.deployWorkload(ctx, &receiver, upstream); err != nil {
		logger.Error(err, "deploy Receiver")
		builder.set(ReceiverDeployedCondition, metav1.ConditionFalse, ReceiverDeployFailedReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&receiver, corev1.EventTypeWarning, ReceiverDeployFailedReason, "%s", err.Error())
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ReceiverDeployFailedReason,
			Message:            err.Error(),
			ObservedGeneration: receiver.Generation,
		})
		return reconciler.finish(ctx, &receiver, status, builder, err)
	}
	builder.set(ReceiverDeployedCondition, metav1.ConditionTrue, ReceiverDeployedReason,
		"Receiver Deployment and Service are up to date")

	if availableReplicas(ctx, reconciler.Client, receiverDeploymentName(receiver.Name), receiver.Namespace) > 0 {
		builder.setCondition(readyCondition(builder.conditions, receiver.Generation, "receiver is available"))
	} else {
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ReceiverNotAvailableReason,
			Message:            "Receiver Deployment has no available replicas",
			ObservedGeneration: receiver.Generation,
		})
	}
	logger.Info("reconciled Receiver")
	return reconciler.finish(ctx, &receiver, status, builder, nil)
}

// upstream is where a Receiver forwards its connections.
type upstream struct {
	mode string
	host string
	port int32
}

// resolveUpstream validates protocolRef when set and the Dispatcher otherwise,
// recording the ProtocolResolved and DispatcherAvailable conditions.
func (reconciler *ReceiverReconciler) resolveUpstream(
	ctx context.Context,
	receiver *axisv1alpha1.Receiver,
	builder *conditionBuilder,
) (upstream, bool) {
	if receiver.Spec.ProtocolRef == nil {
		builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionTrue, ReceiverNotRequiredReason,
			"protocolRef is not set")
		serviceKey := client.ObjectKey{
			Namespace: reconciler.Options.DispatcherNamespace,
			Name:      reconciler.Options.DispatcherName,
		}
		var dispatcher corev1.Service
		err := reconciler.Get(ctx, serviceKey, &dispatcher)
		switch {
		case err == nil:
			builder.set(ReceiverDispatcherAvailableCondition, metav1.ConditionTrue, ReceiverDispatcherAvailableReason,
				"Dispatcher Service %s has endpoints", serviceKey)
		case apierrors.IsNotFound(err):
			builder.set(ReceiverDispatcherAvailableCondition, metav1.ConditionFalse, ReceiverDispatcherUnavailableReason,
				"Dispatcher Service %s not found", serviceKey)
		default:
			builder.set(ReceiverDispatcherAvailableCondition, metav1.ConditionFalse, ReceiverDispatcherUnavailableReason,
				"get Dispatcher Service %s: %v", serviceKey, err)
		}
		if err != nil {
			return upstream{}, false
		}
		return upstream{mode: UpstreamDispatcher, host: reconciler.dispatcherHost(), port: DispatcherPort}, true
	}

	protocolKey := client.ObjectKey{Namespace: receiver.Namespace, Name: *receiver.Spec.ProtocolRef}
	var protocol axisv1alpha1.Protocol
	err := reconciler.Get(ctx, protocolKey, &protocol)
	switch {
	case err == nil:
		if _, ruleErr := identify.CompileProtocolRules(&protocol); ruleErr != nil {
			builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionFalse, ReceiverProtocolInvalidReason,
				"Protocol %s has invalid rules: %v", protocolKey, ruleErr)
			break
		}
		if _, headerErr := identify.CompileHeader(&protocol); headerErr != nil {
			builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionFalse, ReceiverProtocolInvalidReason,
				"Protocol %s has an invalid header: %v", protocolKey, headerErr)
			break
		}
		if receiverTransport(receiver) != protocolTransport(&protocol) {
			builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionFalse, ReceiverProtocolInvalidReason,
				"Receiver transport %s differs from Protocol transport %s",
				receiverTransport(receiver), protocolTransport(&protocol))
			break
		}
		builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionTrue, ReceiverProtocolResolvedReason,
			"Protocol %s resolved", protocolKey)
		builder.set(ReceiverDispatcherAvailableCondition, metav1.ConditionTrue, ReceiverNotRequiredReason,
			"protocolRef is set")
		return upstream{mode: UpstreamProtocol, host: coreHost(&protocol), port: ProtocolCorePort}, true
	case apierrors.IsNotFound(err):
		builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionFalse, ReceiverProtocolNotFoundReason,
			"Protocol %s not found", protocolKey)
	default:
		builder.set(ReceiverProtocolResolvedCondition, metav1.ConditionFalse, ReceiverProtocolInvalidReason,
			"get Protocol %s: %v", protocolKey, err)
	}
	builder.set(ReceiverDispatcherAvailableCondition, metav1.ConditionTrue, ReceiverNotRequiredReason,
		"protocolRef is set")
	return upstream{}, false
}

func (reconciler *ReceiverReconciler) dispatcherHost() string {
	return fmt.Sprintf("%s.%s.svc", reconciler.Options.DispatcherName, reconciler.Options.DispatcherNamespace)
}

// finish stores the conditions and returns the result, preferring a status
// patch error over the reconcile error when both fail.
func (reconciler *ReceiverReconciler) finish(
	ctx context.Context,
	receiver *axisv1alpha1.Receiver,
	status axisv1alpha1.ReceiverStatus,
	builder *conditionBuilder,
	reconcileErr error,
) (ctrl.Result, error) {
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, receiver, status); err != nil {
		if reconcileErr != nil {
			return ctrl.Result{}, fmt.Errorf("patch Receiver status: %v (reconcile error: %w)", err, reconcileErr)
		}
		return ctrl.Result{}, fmt.Errorf("patch Receiver status: %w", err)
	}
	return ctrl.Result{}, reconcileErr
}

func (reconciler *ReceiverReconciler) deployWorkload(
	ctx context.Context,
	receiver *axisv1alpha1.Receiver,
	target upstream,
) error {
	service := receiverService(receiver)
	if err := setControllerOwner(receiver, service, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Service owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, service); err != nil {
		return fmt.Errorf("apply Service: %w", err)
	}

	deployment := receiverDeployment(receiver, target, reconciler.Options)
	if err := setControllerOwner(receiver, deployment, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Deployment owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, deployment); err != nil {
		return fmt.Errorf("apply Deployment: %w", err)
	}
	return nil
}

func (reconciler *ReceiverReconciler) deleteWorkload(ctx context.Context, receiver *axisv1alpha1.Receiver) error {
	objects := []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
			Namespace: receiver.Namespace, Name: receiverDeploymentName(receiver.Name),
		}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Namespace: receiver.Namespace, Name: receiver.Name,
		}},
	}
	for _, object := range objects {
		if err := reconciler.Delete(ctx, object); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
		}
	}
	return nil
}

func (reconciler *ReceiverReconciler) patchStatus(
	ctx context.Context,
	receiver *axisv1alpha1.Receiver,
	status axisv1alpha1.ReceiverStatus,
) error {
	if statusEqual(receiver.Status, status) {
		return nil
	}
	desired := receiver.DeepCopy()
	desired.Status = status
	return reconciler.Status().Patch(ctx, desired, client.MergeFrom(receiver))
}

// availableReplicas returns the number of available replicas of a
// Deployment, or 0 when it does not exist.
func availableReplicas(ctx context.Context, reader client.Client, namespace string, name string) int32 {
	var deployment appsv1.Deployment
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &deployment); err != nil {
		return 0
	}
	return deployment.Status.AvailableReplicas
}

// SetupWithManager registers the Receiver controller with manager.
func (reconciler *ReceiverReconciler) SetupWithManager(manager ctrl.Manager) error {
	if reconciler.Recorder == nil {
		reconciler.Recorder = manager.GetEventRecorderFor("receiver-controller")
	}
	return ctrl.NewControllerManagedBy(manager).
		Named("receiver-controller").
		For(&axisv1alpha1.Receiver{}, builder.WithPredicates(generationChangedPredicate())).
		Watches(
			&axisv1alpha1.Protocol{},
			handler.EnqueueRequestsFromMapFunc(reconciler.receiversOfProtocol),
			builder.WithPredicates(generationChangedPredicate()),
		).
		Watches(
			&appsv1.Deployment{},
			handler.EnqueueRequestForOwner(
				manager.GetScheme(),
				manager.GetClient().RESTMapper(),
				&axisv1alpha1.Receiver{},
			),
			builder.WithPredicates(deploymentStatusChangedPredicate()),
		).
		Complete(reconciler)
}

// receiversOfProtocol maps a Protocol event to the Receivers in the same
// namespace that reference it.
func (reconciler *ReceiverReconciler) receiversOfProtocol(
	ctx context.Context,
	protocol client.Object,
) []reconcile.Request {
	var receivers axisv1alpha1.ReceiverList
	if err := reconciler.List(ctx, &receivers, client.InNamespace(protocol.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, receiver := range receivers.Items {
		if receiver.Spec.ProtocolRef != nil && *receiver.Spec.ProtocolRef == protocol.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&receiver)})
		}
	}
	return requests
}
