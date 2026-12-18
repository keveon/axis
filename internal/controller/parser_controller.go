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
)

// Parser conditions.
const (
	ParserProtocolResolvedCondition = "ProtocolResolved"
	ParserDeployedCondition         = "Deployed"
	ParserRegisteredCondition       = "Registered"

	ParserProtocolResolvedReason = "ProtocolResolved"
	ParserProtocolNotFoundReason = "ProtocolNotFound"

	ParserDeployedReason      = "Deployed"
	ParserDeployFailedReason  = "DeployFailed"
	ParserDeploySkippedReason = "DeploySkipped"

	ParserRegisteredReason    = "Registered"
	ParserNotRegisteredReason = "NotRegistered"
	ParserScaledToZeroReason  = "ScaledToZero"

	ParserParserNotAvailableReason = "ParserNotAvailable"
)

// ParserReconciler resolves a Parser's Protocol and deploys the Parser
// workload.
type ParserReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	Options  Options
	// Registry reports live Parser registrations. It is optional; without it
	// the Registered condition stays false with reason NotRegistered.
	Registry ParserRegistry
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=parsers,verbs=get;list;watch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=parsers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=parsers/finalizers,verbs=update

// Reconcile resolves the Parser's Protocol and keeps the Parser Deployment and
// Service in sync with the spec.
func (reconciler *ParserReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("parser", request.NamespacedName)
	var parser axisv1alpha1.Parser
	if err := reconciler.Get(ctx, request.NamespacedName, &parser); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := parser.DeepCopy().Status
	status.ObservedGeneration = parser.Generation
	builder := newConditionBuilder(parser.Generation, status.Conditions)

	var protocol axisv1alpha1.Protocol
	protocolKey := client.ObjectKey{Namespace: parser.Namespace, Name: parser.Spec.ProtocolRef}
	err := reconciler.Get(ctx, protocolKey, &protocol)
	switch {
	case err == nil:
		builder.set(ParserProtocolResolvedCondition, metav1.ConditionTrue, ParserProtocolResolvedReason,
			"Protocol %s/%s resolved", protocol.Namespace, protocol.Name)
	case apierrors.IsNotFound(err):
		builder.set(ParserProtocolResolvedCondition, metav1.ConditionFalse, ParserProtocolNotFoundReason,
			"Protocol %s not found", protocolKey)
	default:
		return ctrl.Result{}, fmt.Errorf("get Protocol %s: %w", protocolKey, err)
	}
	resolved := err == nil

	if !resolved {
		if deleteErr := reconciler.deleteWorkload(ctx, &parser); deleteErr != nil {
			return ctrl.Result{}, deleteErr
		}
		builder.set(ParserDeployedCondition, metav1.ConditionFalse, ParserDeploySkippedReason,
			"Parser is not deployed while its Protocol is missing")
		builder.set(ParserRegisteredCondition, metav1.ConditionFalse, ParserNotRegisteredReason,
			"Parser is not deployed")
		builder.setCondition(readyCondition(builder.conditions, parser.Generation, "parser configuration is invalid"))
		return reconciler.finish(ctx, &parser, status, builder, nil)
	}

	if err := reconciler.deployWorkload(ctx, &parser, &protocol); err != nil {
		logger.Error(err, "deploy Parser")
		builder.set(ParserDeployedCondition, metav1.ConditionFalse, ParserDeployFailedReason, "%s", err.Error())
		reconciler.Recorder.Eventf(&parser, corev1.EventTypeWarning, ParserDeployFailedReason, "%s", err.Error())
		builder.setCondition(metav1.Condition{
			Type:               ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ParserDeployFailedReason,
			Message:            err.Error(),
			ObservedGeneration: parser.Generation,
		})
		return reconciler.finish(ctx, &parser, status, builder, err)
	}
	builder.set(ParserDeployedCondition, metav1.ConditionTrue, ParserDeployedReason,
		"Parser Deployment and Service are up to date")

	switch {
	case parserReplicas(&parser) == 0:
		builder.set(ParserRegisteredCondition, metav1.ConditionFalse, ParserScaledToZeroReason, "replicas is 0")
	case reconciler.registered(ctx, &parser):
		builder.set(ParserRegisteredCondition, metav1.ConditionTrue, ParserRegisteredReason, "at least one Pod is registered")
	default:
		builder.set(ParserRegisteredCondition, metav1.ConditionFalse, ParserNotRegisteredReason, "no Pod is registered yet")
	}
	builder.setCondition(readyCondition(builder.conditions, parser.Generation, "parser is deployed and registered"))
	logger.Info("reconciled Parser")
	return reconciler.finish(ctx, &parser, status, builder, nil)
}

// finish stores the conditions and returns the result, preferring a status
// patch error over the reconcile error when both fail.
func (reconciler *ParserReconciler) finish(
	ctx context.Context,
	parser *axisv1alpha1.Parser,
	status axisv1alpha1.ParserStatus,
	builder *conditionBuilder,
	reconcileErr error,
) (ctrl.Result, error) {
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, parser, status); err != nil {
		if reconcileErr != nil {
			return ctrl.Result{}, fmt.Errorf("patch Parser status: %v (reconcile error: %w)", err, reconcileErr)
		}
		return ctrl.Result{}, fmt.Errorf("patch Parser status: %w", err)
	}
	return ctrl.Result{}, reconcileErr
}

// ParserRegistry reports whether a Parser has live registrations with the
// core process of its Protocol. The registry lives in the memory of the core
// process and is exposed as a metric; the Operator-side reader arrives with
// the core process itself. Until then the zero value reports not registered.
type ParserRegistry interface {
	// IsRegistered reports whether at least one endpoint of the Parser is
	// registered.
	IsRegistered(ctx context.Context, parser *axisv1alpha1.Parser) bool
}

type noParserRegistry struct{}

func (noParserRegistry) IsRegistered(context.Context, *axisv1alpha1.Parser) bool {
	return false
}

func (reconciler *ParserReconciler) registered(ctx context.Context, parser *axisv1alpha1.Parser) bool {
	if reconciler.Registry == nil {
		return noParserRegistry{}.IsRegistered(ctx, parser)
	}
	return reconciler.Registry.IsRegistered(ctx, parser)
}

func (reconciler *ParserReconciler) deployWorkload(
	ctx context.Context,
	parser *axisv1alpha1.Parser,
	protocol *axisv1alpha1.Protocol,
) error {
	service := parserService(parser)
	if err := setControllerOwner(parser, service, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Service owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, service); err != nil {
		return fmt.Errorf("apply Service: %w", err)
	}

	deployment := parserDeployment(parser, protocol, reconciler.Options)
	if err := setControllerOwner(parser, deployment, reconciler.Scheme); err != nil {
		return fmt.Errorf("set Deployment owner: %w", err)
	}
	if err := apply(ctx, reconciler.Client, deployment); err != nil {
		return fmt.Errorf("apply Deployment: %w", err)
	}
	return nil
}

func (reconciler *ParserReconciler) deleteWorkload(ctx context.Context, parser *axisv1alpha1.Parser) error {
	name := parserDeploymentName(parser.Spec.ProtocolRef, parser.Name)
	objects := []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: parser.Namespace, Name: name}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: parser.Namespace, Name: name}},
	}
	for _, object := range objects {
		if err := reconciler.Delete(ctx, object); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete %s %s: %w", object.GetObjectKind().GroupVersionKind().Kind, object.GetName(), err)
		}
	}
	return nil
}

func (reconciler *ParserReconciler) patchStatus(
	ctx context.Context,
	parser *axisv1alpha1.Parser,
	status axisv1alpha1.ParserStatus,
) error {
	if statusEqual(parser.Status, status) {
		return nil
	}
	desired := parser.DeepCopy()
	desired.Status = status
	return reconciler.Status().Patch(ctx, desired, client.MergeFrom(parser))
}

// SetupWithManager registers the Parser controller with manager.
func (reconciler *ParserReconciler) SetupWithManager(manager ctrl.Manager) error {
	if reconciler.Recorder == nil {
		reconciler.Recorder = manager.GetEventRecorderFor("parser-controller")
	}
	return ctrl.NewControllerManagedBy(manager).
		Named("parser-controller").
		For(&axisv1alpha1.Parser{}, builder.WithPredicates(generationChangedPredicate())).
		Watches(
			&axisv1alpha1.Protocol{},
			handler.EnqueueRequestsFromMapFunc(reconciler.parsersOfProtocol),
			builder.WithPredicates(generationChangedPredicate()),
		).
		Watches(
			&appsv1.Deployment{},
			handler.EnqueueRequestForOwner(
				manager.GetScheme(),
				manager.GetClient().RESTMapper(),
				&axisv1alpha1.Parser{},
			),
			builder.WithPredicates(deploymentStatusChangedPredicate()),
		).
		Complete(reconciler)
}

// parsersOfProtocol maps a Protocol event to the Parsers in the same
// namespace that reference it.
func (reconciler *ParserReconciler) parsersOfProtocol(
	ctx context.Context,
	protocol client.Object,
) []reconcile.Request {
	var parsers axisv1alpha1.ParserList
	if err := reconciler.List(ctx, &parsers, client.InNamespace(protocol.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, parser := range parsers.Items {
		if parser.Spec.ProtocolRef == protocol.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&parser)})
		}
	}
	return requests
}
