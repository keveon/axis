package controller

import (
	"context"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add Kubernetes scheme: %v", err)
	}
	if err := axisv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Axis scheme: %v", err)
	}
	if err := gatewayv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Gateway API scheme: %v", err)
	}
	return scheme
}

func newTestEnvironment(t *testing.T) *envtest.Environment {
	t.Helper()
	return &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "api", "crds"),
			filepath.Join("..", "..", "test", "crds", "gateway-api"),
		},
	}
}

func newTestClient(t *testing.T, config *rest.Config) (client.Client, *ProtocolReconciler, *PipelineReconciler) {
	t.Helper()
	scheme := testScheme(t)
	testClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create test client: %v", err)
	}
	protocolReconciler := &ProtocolReconciler{
		Client:   testClient,
		Scheme:   scheme,
		Recorder: newTestEventRecorder(),
	}
	pipelineReconciler := &PipelineReconciler{
		Client:   testClient,
		Scheme:   scheme,
		Recorder: newTestEventRecorder(),
	}
	return testClient, protocolReconciler, pipelineReconciler
}

func createNamespace(t *testing.T, ctx context.Context, testClient client.Client, name string) {
	t.Helper()
	if err := testClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func createGatewayAndRoute(t *testing.T, ctx context.Context, testClient client.Client, namespace string) {
	t.Helper()
	gateway := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "sensor-gateway", Namespace: namespace},
		Spec: gatewayv1.GatewaySpec{
			GatewayClassName: "axis",
			Listeners: []gatewayv1.Listener{{
				Name:     "tcp",
				Port:     9000,
				Protocol: gatewayv1.TCPProtocolType,
			}},
		},
	}
	if err := testClient.Create(ctx, gateway); err != nil {
		t.Fatalf("create Gateway: %v", err)
	}
	route := &gatewayv1.TCPRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "sensor-tcp", Namespace: namespace},
		Spec: gatewayv1.TCPRouteSpec{
			ParentRefs: []gatewayv1.ParentReference{{
				Group:     ptrTo(gatewayv1.Group(gatewayv1.GroupName)),
				Kind:      ptrTo(gatewayv1.Kind("Gateway")),
				Name:      "sensor-gateway",
				Namespace: ptrTo(gatewayv1.Namespace(namespace)),
			}},
			Rules: []gatewayv1.TCPRouteRule{{
				BackendRefs: []gatewayv1.BackendRef{{
					BackendObjectReference: gatewayv1.BackendObjectReference{
						Group: ptrTo(gatewayv1.Group(corev1.GroupName)),
						Kind:  ptrTo(gatewayv1.Kind("Service")),
						Name:  "axis-ingress",
						Port:  ptrTo(gatewayv1.PortNumber(9000)),
					},
				}},
			}},
		},
	}
	if err := testClient.Create(ctx, route); err != nil {
		t.Fatalf("create TCPRoute: %v", err)
	}
}

func reconcileProtocol(t *testing.T, ctx context.Context, reconciler *ProtocolReconciler, request types.NamespacedName) {
	t.Helper()
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: request}); err != nil {
		t.Fatalf("reconcile Protocol %s: %v", request, err)
	}
}

func reconcilePipeline(t *testing.T, ctx context.Context, reconciler *PipelineReconciler, request types.NamespacedName) {
	t.Helper()
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: request}); err != nil {
		t.Fatalf("reconcile Pipeline %s: %v", request, err)
	}
}

func ptrTo[T any](value T) *T {
	return &value
}
