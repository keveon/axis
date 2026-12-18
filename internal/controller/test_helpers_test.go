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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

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
	return scheme
}

func newTestEnvironment(t *testing.T) *envtest.Environment {
	t.Helper()
	return &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("..", "..", "api", "crds")},
	}
}

type testReconcilers struct {
	client   client.Client
	protocol *ProtocolReconciler
	parser   *ParserReconciler
	receiver *ReceiverReconciler
	sink     *SinkReconciler
}

func newTestReconcilers(t *testing.T, config *rest.Config) testReconcilers {
	t.Helper()
	scheme := testScheme(t)
	testClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create test client: %v", err)
	}
	options := Options{
		Images: Images{
			Receiver:   "registry.internal.example.com/axis/receiver:test",
			Dispatcher: "registry.internal.example.com/axis/dispatcher:test",
			Sink:       "registry.internal.example.com/axis/sink:test",
		},
		NATS:                DefaultNATSCredentials(),
		DispatcherName:      "axis-dispatcher",
		DispatcherNamespace: "axis-test",
	}
	recorder := newTestEventRecorder()
	return testReconcilers{
		client:   testClient,
		protocol: &ProtocolReconciler{Client: testClient, Scheme: scheme, Recorder: recorder, Options: options},
		parser:   &ParserReconciler{Client: testClient, Scheme: scheme, Recorder: recorder, Options: options},
		receiver: &ReceiverReconciler{Client: testClient, Scheme: scheme, Recorder: recorder, Options: options},
		sink:     &SinkReconciler{Client: testClient, Scheme: scheme, Recorder: recorder, Options: options},
	}
}

func createNamespace(t *testing.T, ctx context.Context, testClient client.Client, name string) {
	t.Helper()
	if err := testClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func reconcileOnce(t *testing.T, ctx context.Context, reconciler reconcile.Reconciler, request types.NamespacedName) {
	t.Helper()
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: request}); err != nil {
		t.Fatalf("reconcile %s: %v", request, err)
	}
}

// assertConditions checks observedGeneration and the given conditions.
func assertConditions(
	t *testing.T,
	ctx context.Context,
	testClient client.Client,
	conditions []metav1.Condition,
	generation int64,
	expected map[string]metav1.ConditionStatus,
) {
	t.Helper()
	for conditionType, status := range expected {
		condition := findCondition(conditions, conditionType)
		if condition == nil {
			t.Fatalf("condition %s missing; conditions %#v", conditionType, conditions)
		}
		if condition.Status != status {
			t.Fatalf("condition %s = %s, want %s (message %q)", conditionType, condition.Status, status, condition.Message)
		}
		if condition.ObservedGeneration != generation {
			t.Fatalf("condition %s observedGeneration = %d, want %d", conditionType, condition.ObservedGeneration, generation)
		}
	}
}

func assertReady(t *testing.T, conditions []metav1.Condition, status metav1.ConditionStatus, reason string) {
	t.Helper()
	condition := findCondition(conditions, ConditionReady)
	if condition == nil {
		t.Fatalf("Ready condition missing; conditions %#v", conditions)
	}
	if condition.Status != status || condition.Reason != reason {
		t.Fatalf("Ready = %s/%s, want %s/%s", condition.Status, condition.Reason, status, reason)
	}
}

func sl651Header() []axisv1alpha1.HeaderField {
	return []axisv1alpha1.HeaderField{
		{Name: "startMark", Offset: 0, Length: 2, Encoding: axisv1alpha1.HeaderFieldEncodingHex},
		{Name: "stationAddress", Offset: 3, Length: 5},
	}
}

func sl651Protocol(namespace string, name string) *axisv1alpha1.Protocol {
	return &axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: axisv1alpha1.ProtocolSpec{
			Header: sl651Header(),
			Rules: []axisv1alpha1.ProtocolRule{
				{Kind: axisv1alpha1.ProtocolMatchMagic, Value: "fn4=", Encoding: axisv1alpha1.PayloadEncodingBase64},
			},
			Image: "registry.internal.example.com/axis/protocol-core:test",
		},
	}
}

func nwjcParser(namespace string, protocol string) *axisv1alpha1.Parser {
	return &axisv1alpha1.Parser{
		ObjectMeta: metav1.ObjectMeta{Name: "nwjc", Namespace: namespace},
		Spec: axisv1alpha1.ParserSpec{
			ProtocolRef: protocol,
			Image:       "registry.internal.example.com/parsers/nwjc:test",
		},
	}
}

func ptrTo[T any](value T) *T {
	return &value
}
