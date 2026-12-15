package controller

import (
	"context"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func TestPipelineReconciler(t *testing.T) {
	if _, found := os.LookupEnv("KUBEBUILDER_ASSETS"); !found {
		t.Skip("KUBEBUILDER_ASSETS is not configured")
	}

	testEnv := newTestEnvironment(t)
	if _, err := testEnv.Start(); err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := testEnv.Stop(); err != nil {
			t.Fatalf("stop envtest: %v", err)
		}
	})
	testClient, _, pipelineReconciler := newTestClient(t, testEnv.Config)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const namespace = "axis-test"
	createNamespace(t, ctx, testClient, namespace)
	createGatewayAndRoute(t, ctx, testClient, namespace)
	if err := testClient.Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "axis-ingress", Namespace: namespace},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Port: 9000}},
		},
	}); err != nil {
		t.Fatalf("create Axis Ingress Service: %v", err)
	}
	if err := testClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-credentials", Namespace: namespace},
		StringData: map[string]string{"dsn": "mysql-user:mysql-password@tcp/mysql:3306/database"},
	}); err != nil {
		t.Fatalf("create MySQL Secret: %v", err)
	}

	successRequest := types.NamespacedName{Namespace: namespace, Name: "success"}
	if err := testClient.Create(ctx, &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: successRequest.Name, Namespace: successRequest.Namespace},
		Spec:       testPipelineSpec("sensor-gateway", "sensor-tcp", "mysql-credentials"),
	}); err != nil {
		t.Fatalf("create success Pipeline: %v", err)
	}
	reconcilePipeline(t, ctx, pipelineReconciler, successRequest)
	assertPipelineConditions(t, ctx, testClient, successRequest, map[string]metav1.ConditionStatus{
		PipelineIngressResolvedCondition:  metav1.ConditionTrue,
		PipelineProtocolResolvedCondition: metav1.ConditionTrue,
		PipelineSinksResolvedCondition:    metav1.ConditionTrue,
	})
	assertPipelineReady(t, ctx, testClient, successRequest, metav1.ConditionTrue, "Reconciled")

	missingGatewayRequest := types.NamespacedName{Namespace: namespace, Name: "missing-gateway"}
	pipeline := &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: missingGatewayRequest.Name, Namespace: missingGatewayRequest.Namespace},
		Spec:       testPipelineSpec("missing-gateway", "sensor-tcp", "mysql-credentials"),
	}
	if err := testClient.Create(ctx, pipeline); err != nil {
		t.Fatalf("create missing-gateway Pipeline: %v", err)
	}
	reconcilePipeline(t, ctx, pipelineReconciler, missingGatewayRequest)
	assertPipelineConditions(t, ctx, testClient, missingGatewayRequest, map[string]metav1.ConditionStatus{
		PipelineIngressResolvedCondition: metav1.ConditionFalse,
	})
	assertPipelineReady(t, ctx, testClient, missingGatewayRequest, metav1.ConditionFalse, PipelineIngressNotFoundReason)

	missingProtocolRequest := types.NamespacedName{Namespace: namespace, Name: "missing-protocol"}
	pipeline = &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: missingProtocolRequest.Name, Namespace: missingProtocolRequest.Namespace},
		Spec:       testPipelineSpec("sensor-gateway", "sensor-tcp", "mysql-credentials"),
	}
	pipeline.Spec.Parse = &axisv1alpha1.ParseSpec{ProtocolRef: "missing"}
	if err := testClient.Create(ctx, pipeline); err != nil {
		t.Fatalf("create missing-protocol Pipeline: %v", err)
	}
	reconcilePipeline(t, ctx, pipelineReconciler, missingProtocolRequest)
	assertPipelineConditions(t, ctx, testClient, missingProtocolRequest, map[string]metav1.ConditionStatus{
		PipelineIngressResolvedCondition:  metav1.ConditionTrue,
		PipelineProtocolResolvedCondition: metav1.ConditionFalse,
	})
	assertPipelineReady(t, ctx, testClient, missingProtocolRequest, metav1.ConditionFalse, PipelineProtocolNotFoundReason)

	missingSinkRequest := types.NamespacedName{Namespace: namespace, Name: "missing-sink"}
	pipeline = &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: missingSinkRequest.Name, Namespace: missingSinkRequest.Namespace},
		Spec:       testPipelineSpec("sensor-gateway", "sensor-tcp", "missing-credentials"),
	}
	if err := testClient.Create(ctx, pipeline); err != nil {
		t.Fatalf("create missing-sink Pipeline: %v", err)
	}
	reconcilePipeline(t, ctx, pipelineReconciler, missingSinkRequest)
	assertPipelineConditions(t, ctx, testClient, missingSinkRequest, map[string]metav1.ConditionStatus{
		PipelineIngressResolvedCondition:  metav1.ConditionTrue,
		PipelineProtocolResolvedCondition: metav1.ConditionTrue,
		PipelineSinksResolvedCondition:    metav1.ConditionFalse,
	})
	assertPipelineReady(t, ctx, testClient, missingSinkRequest, metav1.ConditionFalse, PipelineSinkNotFoundReason)
}

func TestPipelineInvalidReferenceEvent(t *testing.T) {
	pipeline := &axisv1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: "sensor", Namespace: "axis", Generation: 2},
		Spec: axisv1alpha1.PipelineSpec{
			Ingress: axisv1alpha1.GatewayIngressSpec{
				Gateway: testReference(axisv1alpha1.GatewayGroup, "Gateway", "gateway", nil),
				Route:   testReference(axisv1alpha1.GatewayGroup, "Gateway", "route", nil),
			},
		},
	}
	reconciler := &PipelineReconciler{Recorder: record.NewFakeRecorder(1)}
	builder := newConditionBuilder(pipeline.Generation, nil)

	if reconciler.resolveIngress(context.Background(), pipeline, builder) {
		t.Fatal("invalid ingress unexpectedly resolved")
	}
	event := <-reconciler.Recorder.(*record.FakeRecorder).Events
	expectedEvent := "Warning IngressInvalid Route reference must use a supported Gateway API route kind"
	if event != expectedEvent && event != expectedEvent+"\n" {
		t.Fatalf("event = %q, want %q", event, expectedEvent)
	}
}

func testPipelineSpec(gatewayName string, routeName string, secretName string) axisv1alpha1.PipelineSpec {
	return axisv1alpha1.PipelineSpec{
		Ingress: axisv1alpha1.GatewayIngressSpec{
			Gateway: testReference(axisv1alpha1.GatewayGroup, "Gateway", gatewayName, nil),
			Route:   testReference(axisv1alpha1.GatewayGroup, "TCPRoute", routeName, nil),
		},
		Sinks: []axisv1alpha1.SinkSpec{{
			Name: "vendor-mysql",
			Type: axisv1alpha1.SinkTypeMySQL,
			MySQL: &axisv1alpha1.MySQLSinkSpec{
				SecretRef: testReference("core", "Secret", secretName, nil),
				Statement: strPtr("INSERT INTO device_metrics (device_id) VALUES (?)"),
			},
		}},
	}
}

func testReference(apiGroup string, kind string, name string, namespace *string) axisv1alpha1.ObjectReference {
	return axisv1alpha1.ObjectReference{
		APIGroup:  apiGroup,
		Kind:      kind,
		Name:      name,
		Namespace: namespace,
	}
}

func strPtr(value string) *string {
	return &value
}

func assertPipelineConditions(
	t *testing.T,
	ctx context.Context,
	testClient client.Client,
	request types.NamespacedName,
	expected map[string]metav1.ConditionStatus,
) {
	t.Helper()
	var pipeline axisv1alpha1.Pipeline
	if err := testClient.Get(ctx, request, &pipeline); err != nil {
		t.Fatalf("get Pipeline %s: %v", request, err)
	}
	if pipeline.Status.ObservedGeneration != pipeline.Generation {
		t.Fatalf("observedGeneration = %d, want %d", pipeline.Status.ObservedGeneration, pipeline.Generation)
	}
	for conditionType, status := range expected {
		condition := findCondition(pipeline.Status.Conditions, conditionType)
		if condition == nil {
			t.Fatalf("condition %s missing; conditions %#v", conditionType, pipeline.Status.Conditions)
		}
		if condition.Status != status {
			t.Fatalf("condition %s = %s, want %s (message %q)", conditionType, condition.Status, status, condition.Message)
		}
		if condition.ObservedGeneration != pipeline.Generation {
			t.Fatalf("condition %s observedGeneration = %d, want %d", conditionType, condition.ObservedGeneration, pipeline.Generation)
		}
	}
}

func assertPipelineReady(
	t *testing.T,
	ctx context.Context,
	testClient client.Client,
	request types.NamespacedName,
	status metav1.ConditionStatus,
	reason string,
) {
	t.Helper()
	var pipeline axisv1alpha1.Pipeline
	if err := testClient.Get(ctx, request, &pipeline); err != nil {
		t.Fatalf("get Pipeline %s: %v", request, err)
	}
	condition := findCondition(pipeline.Status.Conditions, ConditionReady)
	if condition == nil {
		t.Fatalf("Ready condition missing; conditions %#v", pipeline.Status.Conditions)
	}
	if condition.Status != status || condition.Reason != reason {
		t.Fatalf("Ready = %s/%s, want %s/%s", condition.Status, condition.Reason, status, reason)
	}
}
