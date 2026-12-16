package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

const (
	PipelineIngressResolvedCondition  = "IngressResolved"
	PipelineProtocolResolvedCondition = "ProtocolResolved"
	PipelineSinksResolvedCondition    = "SinksResolved"

	PipelineIngressInvalidReason  = "IngressInvalid"
	PipelineIngressNotFoundReason = "IngressNotFound"
	PipelineIngressResolvedReason = "IngressResolved"

	PipelineProtocolNotFoundReason      = "ProtocolNotFound"
	PipelineProtocolInvalidReason       = "ProtocolInvalid"
	PipelineProtocolResolvedReason      = "ProtocolResolved"
	PipelineProtocolNotConfiguredReason = "ProtocolNotConfigured"

	PipelineSinkInvalidReason   = "SinkInvalid"
	PipelineSinkNotFoundReason  = "SinkNotFound"
	PipelineSinksResolvedReason = "SinksResolved"
)

// PipelineReconciler resolves ingress, Protocol and sink references, then
// reports the configuration readiness of the declared data path.
type PipelineReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=pipelines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=axis.keveon.com,resources=pipelines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=pipelines/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=tcproutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=udproutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=tlsroutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=postgresql.cnpg.io,resources=databases,verbs=get;list;watch

// Reconcile validates declared references and status readiness. Data-plane
// consumers are owned by SinkRuntime.
func (reconciler *PipelineReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("pipeline", request.NamespacedName)
	var pipeline axisv1alpha1.Pipeline
	if err := reconciler.Get(ctx, request.NamespacedName, &pipeline); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := pipeline.DeepCopy().Status
	status.ObservedGeneration = pipeline.Generation
	builder := newConditionBuilder(pipeline.Generation, status.Conditions)

	reconciler.resolveIngress(ctx, &pipeline, builder)
	reconciler.resolveProtocol(ctx, &pipeline, builder)
	reconciler.resolveSinks(ctx, &pipeline, builder)
	return reconciler.finishPipeline(ctx, &pipeline, &status, builder, logger)
}

func (reconciler *PipelineReconciler) resolveIngress(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	builder *conditionBuilder,
) bool {
	ingress := pipeline.Spec.Ingress
	if ingress.Gateway.APIGroup != axisv1alpha1.GatewayGroup || ingress.Gateway.Kind != "Gateway" {
		builder.set(PipelineIngressResolvedCondition, metav1.ConditionFalse, PipelineIngressInvalidReason,
			"Gateway reference must use %s/Gateway", axisv1alpha1.GatewayGroup)
		reconciler.warnInvalidReference(pipeline, PipelineIngressInvalidReason,
			"Gateway reference must use %s/Gateway", axisv1alpha1.GatewayGroup)
		return false
	}
	if !validRouteKind(ingress.Route.APIGroup, ingress.Route.Kind) {
		builder.set(PipelineIngressResolvedCondition, metav1.ConditionFalse, PipelineIngressInvalidReason,
			"Route reference must use a supported Gateway API route kind")
		reconciler.warnInvalidReference(pipeline, PipelineIngressInvalidReason,
			"Route reference must use a supported Gateway API route kind")
		return false
	}
	for _, reference := range []axisv1alpha1.ObjectReference{ingress.Gateway, ingress.Route} {
		resolved, err := reconciler.referenceExists(ctx, pipeline, reference)
		if err != nil {
			builder.set(PipelineIngressResolvedCondition, metav1.ConditionFalse, PipelineIngressInvalidReason,
				"%s %s/%s lookup failed: %s", reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name, err.Error())
			reconciler.warnInvalidReference(pipeline, PipelineIngressInvalidReason,
				"%s %s/%s lookup failed: %s", reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name, err.Error())
			return false
		}
		if !resolved {
			builder.set(PipelineIngressResolvedCondition, metav1.ConditionFalse, PipelineIngressNotFoundReason,
				"%s %s/%s not found", reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name)
			reconciler.warnInvalidReference(pipeline, PipelineIngressNotFoundReason,
				"%s %s/%s not found", reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name)
			return false
		}
	}
	builder.set(PipelineIngressResolvedCondition, metav1.ConditionTrue, PipelineIngressResolvedReason, "Gateway and route references resolved")
	return true
}

func (reconciler *PipelineReconciler) resolveProtocol(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	builder *conditionBuilder,
) bool {
	if pipeline.Spec.Parse == nil {
		builder.set(PipelineProtocolResolvedCondition, metav1.ConditionTrue, PipelineProtocolNotConfiguredReason,
			"protocol lookup is not configured")
		return true
	}
	var protocol axisv1alpha1.Protocol
	err := reconciler.Get(ctx, client.ObjectKey{
		Namespace: pipeline.Namespace,
		Name:      pipeline.Spec.Parse.ProtocolRef,
	}, &protocol)
	if apierrors.IsNotFound(err) {
		builder.set(PipelineProtocolResolvedCondition, metav1.ConditionFalse, PipelineProtocolNotFoundReason,
			"Protocol %s/%s not found", pipeline.Namespace, pipeline.Spec.Parse.ProtocolRef)
		reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineProtocolNotFoundReason,
			"Protocol %s/%s not found", pipeline.Namespace, pipeline.Spec.Parse.ProtocolRef)
		return false
	}
	if err != nil {
		builder.set(PipelineProtocolResolvedCondition, metav1.ConditionFalse, PipelineProtocolInvalidReason,
			"Protocol %s/%s lookup failed: %s", pipeline.Namespace, pipeline.Spec.Parse.ProtocolRef, err.Error())
		reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineProtocolInvalidReason,
			"Protocol %s/%s lookup failed: %s", pipeline.Namespace, pipeline.Spec.Parse.ProtocolRef, err.Error())
		return false
	}
	builder.set(PipelineProtocolResolvedCondition, metav1.ConditionTrue, PipelineProtocolResolvedReason,
		"Protocol %s/%s resolved", protocol.Namespace, protocol.Name)
	return true
}

func (reconciler *PipelineReconciler) resolveSinks(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	builder *conditionBuilder,
) bool {
	for index := range pipeline.Spec.Sinks {
		sink := pipeline.Spec.Sinks[index]
		if !validateSinkDelivery(&sink, builder) || !reconciler.resolveSink(ctx, pipeline, &sink, builder) {
			return false
		}
	}
	builder.set(PipelineSinksResolvedCondition, metav1.ConditionTrue, PipelineSinksResolvedReason,
		"all sink references resolved")
	return true
}

func validateSinkDelivery(sink *axisv1alpha1.SinkSpec, builder *conditionBuilder) bool {
	if sink.Delivery == nil {
		return true
	}
	if sink.Delivery.Mode == axisv1alpha1.DeliveryModeAtMostOnce &&
		sink.Delivery.Retry != nil &&
		sink.Delivery.Retry.MaxAttempts != nil &&
		*sink.Delivery.Retry.MaxAttempts > 1 {
		builder.set(PipelineSinksResolvedCondition, metav1.ConditionFalse, PipelineSinkInvalidReason,
			"sink %s AtMostOnce delivery must not configure retries", sink.Name)
		return false
	}
	if sink.Type == axisv1alpha1.SinkTypePostgreSQL && pointerValue(sink.Delivery.DeadLetterTopic) == "" {
		builder.set(PipelineSinksResolvedCondition, metav1.ConditionFalse, PipelineSinkInvalidReason,
			"sink %s PostgreSQL requires deadLetterTopic", sink.Name)
		return false
	}
	return true
}

func (reconciler *PipelineReconciler) resolveSink(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	sink *axisv1alpha1.SinkSpec,
	builder *conditionBuilder,
) bool {
	reference, valid := sinkReference(sink)
	if !valid {
		builder.set(PipelineSinksResolvedCondition, metav1.ConditionFalse, PipelineSinkInvalidReason,
			"sink %s has no resolvable typed target reference", sink.Name)
		reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkInvalidReason,
			"sink %s has no resolvable typed target reference", sink.Name)
		return false
	}
	resolved, err := reconciler.referenceExists(ctx, pipeline, reference)
	if err != nil {
		builder.set(PipelineSinksResolvedCondition, metav1.ConditionFalse, PipelineSinkInvalidReason,
			"sink %s %s %s/%s lookup failed: %s", sink.Name, reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name, err.Error())
		reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkInvalidReason,
			"sink %s %s %s/%s lookup failed: %s", sink.Name, reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name, err.Error())
		return false
	}
	if !resolved {
		builder.set(PipelineSinksResolvedCondition, metav1.ConditionFalse, PipelineSinkNotFoundReason,
			"sink %s %s %s/%s not found", sink.Name, reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name)
		reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, PipelineSinkNotFoundReason,
			"sink %s %s %s/%s not found", sink.Name, reference.Kind, referenceNamespace(pipeline.Namespace, reference.Namespace), reference.Name)
		return false
	}
	return true
}

func (reconciler *PipelineReconciler) referenceExists(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	reference axisv1alpha1.ObjectReference,
) (bool, error) {
	groupVersionKind := schema.GroupVersionKind{
		Group:   referenceGroup(reference.APIGroup),
		Version: "",
		Kind:    reference.Kind,
	}
	mapping, err := reconciler.RESTMapper().RESTMapping(groupVersionKind.GroupKind(), groupVersionKind.Version)
	if err != nil {
		return false, fmt.Errorf("resolve REST mapping: %w", err)
	}
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(mapping.GroupVersionKind)
	err = reconciler.Get(ctx, client.ObjectKey{
		Namespace: referenceNamespace(pipeline.Namespace, reference.Namespace),
		Name:      reference.Name,
	}, object)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

func (reconciler *PipelineReconciler) finishPipeline(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	status *axisv1alpha1.PipelineStatus,
	builder *conditionBuilder,
	logger interface {
		Info(msg string, keysAndValues ...any)
	},
) (ctrl.Result, error) {
	builder.setCondition(readyCondition(builder.conditions, pipeline.Generation, "pipeline configuration is ready"))
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, pipeline, *status); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch Pipeline status: %w", err)
	}
	logger.Info("reconciled Pipeline")
	return ctrl.Result{RequeueAfter: referenceCheckInterval}, nil
}

func (reconciler *PipelineReconciler) patchStatus(
	ctx context.Context,
	pipeline *axisv1alpha1.Pipeline,
	status axisv1alpha1.PipelineStatus,
) error {
	if statusEqual(pipeline.Status, status) {
		return nil
	}
	desired := pipeline.DeepCopy()
	desired.Status = status
	return reconciler.Status().Patch(ctx, desired, client.MergeFrom(pipeline))
}

func (reconciler *PipelineReconciler) SetupWithManager(manager ctrl.Manager) error {
	if reconciler.Recorder == nil {
		reconciler.Recorder = manager.GetEventRecorderFor("pipeline-controller")
	}
	if err := ctrl.NewControllerManagedBy(manager).
		Named("pipeline-controller").
		For(&axisv1alpha1.Pipeline{}, builder.WithPredicates(generationChangedPredicate())).
		Watches(
			&axisv1alpha1.Protocol{},
			handler.EnqueueRequestsFromMapFunc(reconciler.pipelinesReferencingProtocol),
		).
		Watches(
			&gatewayv1.Gateway{},
			handler.EnqueueRequestsFromMapFunc(reconciler.pipelinesReferencingGateway),
			builder.WithPredicates(generationChangedPredicate()),
		).
		Watches(
			&gatewayv1.TCPRoute{},
			handler.EnqueueRequestsFromMapFunc(reconciler.pipelinesReferencingGatewayRoute),
			builder.WithPredicates(generationChangedPredicate()),
		).
		Complete(reconciler); err != nil {
		return err
	}
	return nil
}

// pipelinesReferencingProtocol maps a Protocol event to Pipelines in the same
// namespace whose parse reference points at that Protocol.
func (reconciler *PipelineReconciler) pipelinesReferencingProtocol(
	ctx context.Context,
	protocol client.Object,
) []reconcile.Request {
	var pipelines axisv1alpha1.PipelineList
	if err := reconciler.List(ctx, &pipelines, client.InNamespace(protocol.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, pipeline := range pipelines.Items {
		if pipeline.Spec.Parse != nil && pipeline.Spec.Parse.ProtocolRef == protocol.GetName() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pipeline)})
		}
	}
	return requests
}

// pipelinesReferencingGateway maps a Gateway event to Pipelines in the same
// namespace whose ingress references that Gateway.
func (reconciler *PipelineReconciler) pipelinesReferencingGateway(
	ctx context.Context,
	gateway client.Object,
) []reconcile.Request {
	return reconciler.pipelinesReferencingRouteLike(ctx, gateway, "Gateway")
}

// pipelinesReferencingGatewayRoute maps a TCPRoute event to Pipelines in the
// same namespace whose ingress route references that TCPRoute.
func (reconciler *PipelineReconciler) pipelinesReferencingGatewayRoute(
	ctx context.Context,
	route client.Object,
) []reconcile.Request {
	return reconciler.pipelinesReferencingRouteLike(ctx, route, "TCPRoute")
}

func (reconciler *PipelineReconciler) pipelinesReferencingRouteLike(
	ctx context.Context,
	object client.Object,
	kind string,
) []reconcile.Request {
	var pipelines axisv1alpha1.PipelineList
	if err := reconciler.List(ctx, &pipelines, client.InNamespace(object.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, pipeline := range pipelines.Items {
		ingress := pipeline.Spec.Ingress
		var reference axisv1alpha1.ObjectReference
		switch kind {
		case "Gateway":
			reference = ingress.Gateway
		default:
			reference = ingress.Route
		}
		if reference.Kind == kind && reference.Name == object.GetName() &&
			referenceNamespace(pipeline.Namespace, reference.Namespace) == object.GetNamespace() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pipeline)})
		}
	}
	return requests
}

func validRouteKind(apiGroup string, kind string) bool {
	if apiGroup != axisv1alpha1.GatewayGroup {
		return false
	}
	switch kind {
	case string(axisv1alpha1.RouteKindTCP),
		string(axisv1alpha1.RouteKindUDP),
		string(axisv1alpha1.RouteKindHTTP),
		string(axisv1alpha1.RouteKindTLS):
		return true
	default:
		return false
	}
}

func (reconciler *PipelineReconciler) warnInvalidReference(
	pipeline *axisv1alpha1.Pipeline,
	reason string,
	messageFormat string,
	messageArguments ...any,
) {
	reconciler.Recorder.Eventf(pipeline, corev1.EventTypeWarning, reason, messageFormat, messageArguments...)
}
