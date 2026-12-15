package controller

import (
	"context"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func TestProtocolReconciler(t *testing.T) {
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
	testClient, protocolReconciler, _ := newTestClient(t, testEnv.Config)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	createNamespace(t, ctx, testClient, "axis-test")
	if err := testClient.Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "parser", Namespace: "axis-test"},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Port: 9000}},
		},
	}); err != nil {
		t.Fatalf("create parser Service: %v", err)
	}

	request := types.NamespacedName{Namespace: "axis-test", Name: "success"}
	if err := testClient.Create(ctx, &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Rules: []axisv1alpha1.ProtocolRule{
				{Kind: axisv1alpha1.ProtocolMatchPrefix, Value: "##"},
			},
			Parser: axisv1alpha1.ParserReference{Name: "parser", Port: 9000},
		},
	}); err != nil {
		t.Fatalf("create success Protocol: %v", err)
	}
	result, err := protocolReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: request})
	if err != nil {
		t.Fatalf("reconcile success Protocol: %v", err)
	}
	if result.Requeue {
		t.Fatal("success Protocol unexpectedly requested requeue")
	}
	if result.RequeueAfter != referenceCheckInterval {
		t.Fatalf("RequeueAfter = %s, want %s", result.RequeueAfter, referenceCheckInterval)
	}
	assertProtocolConditions(t, ctx, testClient, request, map[string]metav1.ConditionStatus{
		ProtocolRulesValidCondition:     metav1.ConditionTrue,
		ProtocolParserResolvedCondition: metav1.ConditionTrue,
	})

	request = types.NamespacedName{Namespace: "axis-test", Name: "invalid"}
	if err := testClient.Create(ctx, &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Rules: []axisv1alpha1.ProtocolRule{
				{Kind: axisv1alpha1.ProtocolMatchPrefix, Value: "not-base64!", Encoding: axisv1alpha1.PayloadEncodingBase64},
			},
			Parser: axisv1alpha1.ParserReference{Name: "parser", Port: 9000},
		},
	}); err != nil {
		t.Fatalf("create invalid Protocol: %v", err)
	}
	reconcileProtocol(t, ctx, protocolReconciler, request)
	assertProtocolConditions(t, ctx, testClient, request, map[string]metav1.ConditionStatus{
		ProtocolRulesValidCondition: metav1.ConditionFalse,
	})
	assertReady(t, ctx, testClient, request, metav1.ConditionFalse, ProtocolRulesInvalidReason)

	request = types.NamespacedName{Namespace: "axis-test", Name: "missing-parser"}
	if err := testClient.Create(ctx, &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Rules:  []axisv1alpha1.ProtocolRule{{Kind: axisv1alpha1.ProtocolMatchPrefix, Value: "##"}},
			Parser: axisv1alpha1.ParserReference{Name: "missing", Port: 9000},
		},
	}); err != nil {
		t.Fatalf("create missing-parser Protocol: %v", err)
	}
	reconcileProtocol(t, ctx, protocolReconciler, request)
	assertProtocolConditions(t, ctx, testClient, request, map[string]metav1.ConditionStatus{
		ProtocolRulesValidCondition: metav1.ConditionTrue,
	})
	assertReady(t, ctx, testClient, request, metav1.ConditionFalse, ProtocolParserNotFoundReason)

	var before axisv1alpha1.Protocol
	if err := testClient.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "success"}, &before); err != nil {
		t.Fatalf("get success Protocol: %v", err)
	}
	if err := testClient.Delete(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "parser", Namespace: "axis-test"},
	}); err != nil {
		t.Fatalf("delete parser Service: %v", err)
	}
	reconcileProtocol(t, ctx, protocolReconciler, types.NamespacedName{Namespace: "axis-test", Name: "success"})
	assertProtocolConditions(t, ctx, testClient, types.NamespacedName{Namespace: "axis-test", Name: "success"}, map[string]metav1.ConditionStatus{
		ProtocolParserResolvedCondition: metav1.ConditionFalse,
	})
	assertReady(t, ctx, testClient, types.NamespacedName{Namespace: "axis-test", Name: "success"}, metav1.ConditionFalse, ProtocolParserNotFoundReason)

	var after axisv1alpha1.Protocol
	if err := testClient.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "success"}, &after); err != nil {
		t.Fatalf("get success Protocol after deletion: %v", err)
	}
	for _, conditionType := range []string{ProtocolRulesValidCondition} {
		beforeCondition := findCondition(before.Status.Conditions, conditionType)
		afterCondition := findCondition(after.Status.Conditions, conditionType)
		if beforeCondition == nil || afterCondition == nil {
			t.Fatalf("condition %s missing", conditionType)
		}
		if !beforeCondition.LastTransitionTime.Equal(&afterCondition.LastTransitionTime) {
			t.Fatalf("condition %s LastTransitionTime changed from %s to %s without a status change",
				conditionType, beforeCondition.LastTransitionTime, afterCondition.LastTransitionTime)
		}
	}
}

func assertProtocolConditions(
	t *testing.T,
	ctx context.Context,
	testClient client.Client,
	request types.NamespacedName,
	expected map[string]metav1.ConditionStatus,
) {
	t.Helper()
	var protocol axisv1alpha1.Protocol
	if err := testClient.Get(ctx, request, &protocol); err != nil {
		t.Fatalf("get Protocol %s: %v", request, err)
	}
	if protocol.Status.ObservedGeneration != protocol.Generation {
		t.Fatalf("observedGeneration = %d, want %d", protocol.Status.ObservedGeneration, protocol.Generation)
	}
	for conditionType, status := range expected {
		condition := findCondition(protocol.Status.Conditions, conditionType)
		if condition == nil {
			t.Fatalf("condition %s missing; conditions %#v", conditionType, protocol.Status.Conditions)
		}
		if condition.Status != status {
			t.Fatalf("condition %s = %s, want %s (message %q)", conditionType, condition.Status, status, condition.Message)
		}
		if condition.ObservedGeneration != protocol.Generation {
			t.Fatalf("condition %s observedGeneration = %d, want %d", conditionType, condition.ObservedGeneration, protocol.Generation)
		}
	}
}

func assertReady(
	t *testing.T,
	ctx context.Context,
	testClient client.Client,
	request types.NamespacedName,
	status metav1.ConditionStatus,
	reason string,
) {
	t.Helper()
	var protocol axisv1alpha1.Protocol
	if err := testClient.Get(ctx, request, &protocol); err != nil {
		t.Fatalf("get Protocol %s: %v", request, err)
	}
	condition := findCondition(protocol.Status.Conditions, ConditionReady)
	if condition == nil {
		t.Fatalf("Ready condition missing; conditions %#v", protocol.Status.Conditions)
	}
	if condition.Status != status || condition.Reason != reason {
		t.Fatalf("Ready = %s/%s, want %s/%s", condition.Status, condition.Reason, status, reason)
	}
}
