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
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func TestReceiverReconciler(t *testing.T) {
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
	if err := reconcilers.client.Create(ctx, sl651Protocol("axis-test", "sl651")); err != nil {
		t.Fatalf("create Protocol: %v", err)
	}

	t.Run("protocol mode bypasses the Dispatcher", func(t *testing.T) {
		receiver := &axisv1alpha1.Receiver{
			ObjectMeta: metav1.ObjectMeta{Name: "pinned", Namespace: "axis-test"},
			Spec: axisv1alpha1.ReceiverSpec{
				Port:        9201,
				Transport:   axisv1alpha1.TransportTCP,
				ProtocolRef: ptrTo("sl651"),
			},
		}
		if err := reconcilers.client.Create(ctx, receiver); err != nil {
			t.Fatalf("create Receiver: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "pinned"}
		reconcileOnce(t, ctx, reconcilers.receiver, key)

		deployment := getDeployment(t, ctx, reconcilers.client, "axis-test", "pinned-receiver")
		env := envMap(deployment.Spec.Template.Spec.Containers[0].Env)
		if env[EnvUpstreamMode] != UpstreamProtocol || env[EnvUpstreamHost] != "sl651.axis-test.svc" || env[EnvUpstreamPort] != "9000" {
			t.Errorf("upstream env = mode %q host %q port %q", env[EnvUpstreamMode], env[EnvUpstreamHost], env[EnvUpstreamPort])
		}
		if env[EnvReceiverPort] != "9201" || env[EnvReceiverTransport] != "TCP" || env[EnvReceiverName] != "pinned" || env[EnvNamespace] != "axis-test" {
			t.Errorf("receiver env = %v", env)
		}

		service := getService(t, ctx, reconcilers.client, "axis-test", "pinned")
		if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != 9201 || service.Spec.Ports[0].TargetPort != intstr.FromInt32(9201) {
			t.Errorf("Service ports = %v, want port and targetPort 9201", service.Spec.Ports)
		}

		var after axisv1alpha1.Receiver
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Receiver: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			ReceiverProtocolResolvedCondition:    metav1.ConditionTrue,
			ReceiverDispatcherAvailableCondition: metav1.ConditionTrue,
			ReceiverDeployedCondition:            metav1.ConditionTrue,
		})
	})

	t.Run("dispatcher mode requires the Dispatcher Service", func(t *testing.T) {
		receiver := &axisv1alpha1.Receiver{
			ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "axis-test"},
			Spec:       axisv1alpha1.ReceiverSpec{Port: 9000, Transport: axisv1alpha1.TransportTCP},
		}
		if err := reconcilers.client.Create(ctx, receiver); err != nil {
			t.Fatalf("create Receiver: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "shared"}

		reconcileOnce(t, ctx, reconcilers.receiver, key)
		var missing axisv1alpha1.Receiver
		if err := reconcilers.client.Get(ctx, key, &missing); err != nil {
			t.Fatalf("get Receiver: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, missing.Status.Conditions, missing.Generation, map[string]metav1.ConditionStatus{
			ReceiverDispatcherAvailableCondition: metav1.ConditionFalse,
		})
		assertReady(t, missing.Status.Conditions, metav1.ConditionFalse, ReceiverDispatcherUnavailableReason)

		if err := reconcilers.client.Create(ctx, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "axis-dispatcher", Namespace: "axis-test"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: DispatcherPort}}},
		}); err != nil {
			t.Fatalf("create Dispatcher Service: %v", err)
		}
		reconcileOnce(t, ctx, reconcilers.receiver, key)
		deployment := getDeployment(t, ctx, reconcilers.client, "axis-test", "shared-receiver")
		env := envMap(deployment.Spec.Template.Spec.Containers[0].Env)
		if env[EnvUpstreamMode] != UpstreamDispatcher || env[EnvUpstreamHost] != "axis-dispatcher.axis-test.svc" || env[EnvUpstreamPort] != "9100" {
			t.Errorf("upstream env = %v", env)
		}
		var ready axisv1alpha1.Receiver
		if err := reconcilers.client.Get(ctx, key, &ready); err != nil {
			t.Fatalf("get Receiver: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, ready.Status.Conditions, ready.Generation, map[string]metav1.ConditionStatus{
			ReceiverProtocolResolvedCondition:    metav1.ConditionTrue,
			ReceiverDispatcherAvailableCondition: metav1.ConditionTrue,
		})
	})

	t.Run("transport must match the Protocol", func(t *testing.T) {
		receiver := &axisv1alpha1.Receiver{
			ObjectMeta: metav1.ObjectMeta{Name: "mismatch", Namespace: "axis-test"},
			Spec: axisv1alpha1.ReceiverSpec{
				Port:        9202,
				Transport:   axisv1alpha1.TransportUDP,
				ProtocolRef: ptrTo("sl651"),
			},
		}
		if err := reconcilers.client.Create(ctx, receiver); err != nil {
			t.Fatalf("create Receiver: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "mismatch"}
		reconcileOnce(t, ctx, reconcilers.receiver, key)
		var after axisv1alpha1.Receiver
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Receiver: %v", err)
		}
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, ReceiverProtocolInvalidReason)
		var orphan appsv1.Deployment
		if err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "mismatch-receiver"}, &orphan); err == nil {
			t.Fatal("Receiver Deployment exists despite a transport mismatch")
		}
	})
}

func getDeployment(t *testing.T, ctx context.Context, reader client.Client, namespace string, name string) appsv1.Deployment {
	t.Helper()
	var deployment appsv1.Deployment
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &deployment); err != nil {
		t.Fatalf("get Deployment %s/%s: %v", namespace, name, err)
	}
	return deployment
}

func getService(t *testing.T, ctx context.Context, reader client.Client, namespace string, name string) corev1.Service {
	t.Helper()
	var service corev1.Service
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &service); err != nil {
		t.Fatalf("get Service %s/%s: %v", namespace, name, err)
	}
	return service
}
