package controller

import (
	"context"
	"fmt"
	"reflect"
	"time"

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
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// referenceCheckInterval bounds how long a reference may stay stale between
// change events, covering referenced kinds the controllers do not watch.
const referenceCheckInterval = 5 * time.Minute

const (
	ProtocolRulesValidCondition = "RulesValid"

	ProtocolParserResolvedCondition = "ParserResolved"

	ProtocolRulesValidReason   = "RulesValid"
	ProtocolRulesInvalidReason = "RulesInvalid"

	ProtocolParserNotFoundReason = "ParserNotFound"
	ProtocolParserResolvedReason = "ParserResolved"
)

// ProtocolReconciler validates Protocol configuration and references, then
// reports whether the identification configuration is ready for Axis Ingress.
type ProtocolReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=axis.keveon.com,resources=protocols/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete

// Reconcile validates and reports Protocol readiness without deploying the
// parser workload or exposing ports.
func (reconciler *ProtocolReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("protocol", request.NamespacedName)
	var protocol axisv1alpha1.Protocol
	if err := reconciler.Get(ctx, request.NamespacedName, &protocol); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	status := protocol.DeepCopy().Status
	status.ObservedGeneration = protocol.Generation
	builder := newConditionBuilder(protocol.Generation, status.Conditions)

	if _, err := identify.CompileProtocolRules(&protocol); err != nil {
		builder.set(ProtocolRulesValidCondition, metav1.ConditionFalse, ProtocolRulesInvalidReason, "%s", err.Error())
		builder.setCondition(readyCondition(builder.conditions, protocol.Generation, "protocol rules are invalid"))
		status.Conditions = builder.conditions
		reconciler.Recorder.Eventf(&protocol, corev1.EventTypeWarning, ProtocolRulesInvalidReason, "%s", err.Error())
		if err := reconciler.patchStatus(ctx, &protocol, status); err != nil {
			return ctrl.Result{}, fmt.Errorf("patch Protocol status: %w", err)
		}
		return ctrl.Result{RequeueAfter: referenceCheckInterval}, nil
	}
	builder.set(ProtocolRulesValidCondition, metav1.ConditionTrue, ProtocolRulesValidReason, "all identification rules compiled")

	parser := &corev1.Service{}
	parserRef := protocol.Spec.Parser
	parserNamespace := referenceNamespace(protocol.Namespace, parserRef.Namespace)
	err := reconciler.Get(ctx, client.ObjectKey{
		Namespace: parserNamespace,
		Name:      parserRef.Name,
	}, parser)
	switch {
	case err == nil:
		if parserRef.Port < 1 || parserRef.Port > 65535 {
			builder.set(ProtocolParserResolvedCondition, metav1.ConditionFalse, ProtocolParserNotFoundReason,
				"parser Service %s/%s port %d is outside the valid range", parserNamespace, parserRef.Name, parserRef.Port)
		} else {
			builder.set(ProtocolParserResolvedCondition, metav1.ConditionTrue, ProtocolParserResolvedReason,
				"parser Service %s/%s port %d resolved", parserNamespace, parserRef.Name, parserRef.Port)
		}
	case apierrors.IsNotFound(err):
		builder.set(ProtocolParserResolvedCondition, metav1.ConditionFalse, ProtocolParserNotFoundReason,
			"parser Service %s/%s not found", parserNamespace, parserRef.Name)
	default:
		return ctrl.Result{}, fmt.Errorf("get parser Service %s/%s: %w", parserNamespace, parserRef.Name, err)
	}

	ready := readyCondition(builder.conditions, protocol.Generation, "protocol configuration is ready")
	builder.setCondition(ready)
	status.Conditions = builder.conditions
	if err := reconciler.patchStatus(ctx, &protocol, status); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch Protocol status: %w", err)
	}
	logger.Info("reconciled Protocol")
	return ctrl.Result{RequeueAfter: referenceCheckInterval}, nil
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
			&corev1.Service{},
			handler.EnqueueRequestsFromMapFunc(reconciler.protocolsReferencingService),
			builder.WithPredicates(generationChangedPredicate()),
		).
		Complete(reconciler)
}

// protocolsReferencingService maps a Service event to the Protocols in the
// same namespace whose parser reference points at that Service.
func (reconciler *ProtocolReconciler) protocolsReferencingService(
	ctx context.Context,
	service client.Object,
) []reconcile.Request {
	var protocols axisv1alpha1.ProtocolList
	if err := reconciler.List(ctx, &protocols, client.InNamespace(service.GetNamespace())); err != nil {
		return nil
	}
	var requests []reconcile.Request
	for _, protocol := range protocols.Items {
		parser := protocol.Spec.Parser
		if parser.Name == service.GetName() && referenceNamespace(protocol.Namespace, parser.Namespace) == service.GetNamespace() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&protocol)})
		}
	}
	return requests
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

func referenceNamespace(parent string, namespace *string) string {
	if namespace == nil {
		return parent
	}
	return *namespace
}

func statusEqual[T any](current T, desired T) bool {
	return reflect.DeepEqual(current, desired)
}

func generationChangedPredicate() predicate.Predicate {
	return predicate.GenerationChangedPredicate{}
}
