package controller

import (
	"context"
	"os"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
	reconcilers := newTestReconcilers(t, testEnv.Config)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	createNamespace(t, ctx, reconcilers.client, "axis-test")

	t.Run("deploys the core process and reports Ready", func(t *testing.T) {
		protocol := sl651Protocol("axis-test", "sl651")
		if err := reconcilers.client.Create(ctx, protocol); err != nil {
			t.Fatalf("create Protocol: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "sl651"}
		reconcileOnce(t, ctx, reconcilers.protocol, key)

		var deployment appsv1.Deployment
		if err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "sl651-core"}, &deployment); err != nil {
			t.Fatalf("get core Deployment: %v", err)
		}
		if *deployment.Spec.Replicas != 1 {
			t.Errorf("Replicas = %d, want 1", *deployment.Spec.Replicas)
		}
		if deployment.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
			t.Errorf("Strategy = %s, want Recreate", deployment.Spec.Strategy.Type)
		}
		if len(deployment.Spec.Template.Spec.Containers) != 1 || deployment.Spec.Template.Spec.Containers[0].Image != protocol.Spec.Image {
			t.Errorf("core container image = %v, want %s", deployment.Spec.Template.Spec.Containers, protocol.Spec.Image)
		}
		if !isOwnedBy(t, &deployment, protocol) {
			t.Error("core Deployment is not owned by the Protocol")
		}
		env := deployment.Spec.Template.Spec.Containers[0].Env
		if !hasEnv(env, EnvProtocolName, protocol.Name) || !hasEnv(env, EnvNamespace, protocol.Namespace) {
			t.Errorf("core env = %v, want %s=%s and %s=%s", env, EnvProtocolName, protocol.Name, EnvNamespace, protocol.Namespace)
		}

		var service corev1.Service
		if err := reconcilers.client.Get(ctx, key, &service); err != nil {
			t.Fatalf("get core Service: %v", err)
		}
		if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != ProtocolCorePort || service.Spec.Ports[0].TargetPort.String() != CorePortName {
			t.Errorf("Service ports = %v, want port %d targetPort %s", service.Spec.Ports, ProtocolCorePort, CorePortName)
		}

		var after axisv1alpha1.Protocol
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Protocol: %v", err)
		}
		if after.Status.ObservedGeneration != after.Generation {
			t.Fatalf("observedGeneration = %d, want %d", after.Status.ObservedGeneration, after.Generation)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			ProtocolRulesValidCondition:  metav1.ConditionTrue,
			ProtocolHeaderValidCondition: metav1.ConditionTrue,
			ProtocolDeployedCondition:    metav1.ConditionTrue,
		})
		// envtest has no kubelet, so no replica ever becomes available.
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, ProtocolCoreNotAvailableReason)
	})

	t.Run("rejects an overlapping header and removes the workload", func(t *testing.T) {
		protocol := sl651Protocol("axis-test", "broken")
		protocol.Spec.Header = append(protocol.Spec.Header,
			axisv1alpha1.HeaderField{Name: "password", Offset: 5, Length: 2},
		)
		if err := reconcilers.client.Create(ctx, protocol); err != nil {
			t.Fatalf("create Protocol: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "broken"}
		reconcileOnce(t, ctx, reconcilers.protocol, key)

		var after axisv1alpha1.Protocol
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Protocol: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			ProtocolRulesValidCondition:  metav1.ConditionTrue,
			ProtocolHeaderValidCondition: metav1.ConditionFalse,
			ProtocolDeployedCondition:    metav1.ConditionFalse,
		})
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, ProtocolHeaderInvalidReason)

		var deployment appsv1.Deployment
		err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "broken-core"}, &deployment)
		if err == nil {
			t.Fatal("core Deployment exists for an invalid Protocol")
		}
	})

	t.Run("reconcile is idempotent", func(t *testing.T) {
		key := types.NamespacedName{Namespace: "axis-test", Name: "sl651"}
		var before axisv1alpha1.Protocol
		if err := reconcilers.client.Get(ctx, key, &before); err != nil {
			t.Fatalf("get Protocol: %v", err)
		}
		reconcileOnce(t, ctx, reconcilers.protocol, key)
		var after axisv1alpha1.Protocol
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Protocol: %v", err)
		}
		for _, conditionType := range []string{ProtocolRulesValidCondition, ProtocolHeaderValidCondition, ProtocolDeployedCondition} {
			beforeCondition := findCondition(before.Status.Conditions, conditionType)
			afterCondition := findCondition(after.Status.Conditions, conditionType)
			if beforeCondition == nil || afterCondition == nil {
				t.Fatalf("condition %s missing", conditionType)
			}
			if !beforeCondition.LastTransitionTime.Equal(&afterCondition.LastTransitionTime) {
				t.Fatalf("condition %s LastTransitionTime changed without a status change", conditionType)
			}
		}
	})
}

// isOwnedBy reports whether object has owner as its controller. The owner
// Kind is taken from the Scheme because typed client objects do not carry
// TypeMeta after a Create or Get.
func isOwnedBy(t *testing.T, object metav1.Object, owner client.Object) bool {
	t.Helper()
	gvks, _, err := testScheme(t).ObjectKinds(owner)
	if err != nil || len(gvks) == 0 {
		t.Fatalf("resolve GVK of %T: %v", owner, err)
	}
	for _, reference := range object.GetOwnerReferences() {
		if reference.Kind == gvks[0].Kind && reference.Name == owner.GetName() && reference.Controller != nil && *reference.Controller {
			return true
		}
	}
	return false
}

func hasEnv(env []corev1.EnvVar, name string, value string) bool {
	for _, item := range env {
		if item.Name == name {
			return item.Value == value
		}
	}
	return false
}
