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
)

func TestParserReconciler(t *testing.T) {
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

	t.Run("deploys the Parser with the contract environment", func(t *testing.T) {
		parser := nwjcParser("axis-test", "sl651")
		if err := reconcilers.client.Create(ctx, parser); err != nil {
			t.Fatalf("create Parser: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "nwjc"}
		reconcileOnce(t, ctx, reconcilers.parser, key)

		var deployment appsv1.Deployment
		if err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "sl651-nwjc"}, &deployment); err != nil {
			t.Fatalf("get Parser Deployment: %v", err)
		}
		container := deployment.Spec.Template.Spec.Containers[0]
		if container.Image != parser.Spec.Image {
			t.Errorf("image = %s, want %s", container.Image, parser.Spec.Image)
		}
		if deployment.Spec.Template.Spec.TerminationGracePeriodSeconds == nil || *deployment.Spec.Template.Spec.TerminationGracePeriodSeconds != 60 {
			t.Errorf("terminationGracePeriodSeconds = %v, want 60", deployment.Spec.Template.Spec.TerminationGracePeriodSeconds)
		}

		env := envMap(container.Env)
		want := map[string]string{
			EnvPort:           "9000",
			EnvInputFraming:   FramingStream,
			EnvProtocolName:   "sl651",
			EnvParserName:     "nwjc",
			EnvParserPriority: "100",
			EnvOutputSubject:  "axis.axis-test.sl651.nwjc",
			EnvCoreAddress:    "sl651.axis-test.svc:9000",
		}
		for name, value := range want {
			if env[name] != value {
				t.Errorf("env %s = %q, want %q", name, env[name], value)
			}
		}
		for _, name := range []string{EnvNATSURL, EnvNATSUser, EnvNATSPassword} {
			var found *corev1.EnvVar
			for index := range container.Env {
				if container.Env[index].Name == name {
					found = &container.Env[index]
				}
			}
			if found == nil || found.ValueFrom == nil || found.ValueFrom.SecretKeyRef == nil || found.ValueFrom.SecretKeyRef.Name != "axis-nats" {
				t.Errorf("env %s is not a secretKeyRef to axis-nats: %+v", name, found)
			}
		}

		var service corev1.Service
		if err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "sl651-nwjc"}, &service); err != nil {
			t.Fatalf("get Parser Service: %v", err)
		}
		if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].TargetPort.String() != CodecPortName {
			t.Errorf("Service ports = %v", service.Spec.Ports)
		}

		var after axisv1alpha1.Parser
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Parser: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			ParserProtocolResolvedCondition: metav1.ConditionTrue,
			ParserDeployedCondition:         metav1.ConditionTrue,
			ParserRegisteredCondition:       metav1.ConditionFalse,
		})
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, ParserNotRegisteredReason)
	})

	t.Run("reports a missing Protocol and deploys nothing", func(t *testing.T) {
		parser := nwjcParser("axis-test", "missing")
		parser.Name = "orphan"
		if err := reconcilers.client.Create(ctx, parser); err != nil {
			t.Fatalf("create Parser: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "orphan"}
		reconcileOnce(t, ctx, reconcilers.parser, key)

		var deployment appsv1.Deployment
		if err := reconcilers.client.Get(ctx, types.NamespacedName{Namespace: "axis-test", Name: "missing-orphan"}, &deployment); err == nil {
			t.Fatal("Parser Deployment exists for a Parser without Protocol")
		}
		var after axisv1alpha1.Parser
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Parser: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			ParserProtocolResolvedCondition: metav1.ConditionFalse,
		})
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, ParserProtocolNotFoundReason)
	})

	t.Run("scaled to zero reports ScaledToZero", func(t *testing.T) {
		parser := nwjcParser("axis-test", "sl651")
		parser.Name = "scaled"
		parser.Spec.Replicas = ptrTo(int32(0))
		if err := reconcilers.client.Create(ctx, parser); err != nil {
			t.Fatalf("create Parser: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "scaled"}
		reconcileOnce(t, ctx, reconcilers.parser, key)
		var after axisv1alpha1.Parser
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Parser: %v", err)
		}
		condition := findCondition(after.Status.Conditions, ParserRegisteredCondition)
		if condition == nil || condition.Reason != ParserScaledToZeroReason {
			t.Fatalf("Registered = %+v, want reason %s", condition, ParserScaledToZeroReason)
		}
	})
}

func envMap(env []corev1.EnvVar) map[string]string {
	values := make(map[string]string, len(env))
	for _, entry := range env {
		values[entry.Name] = entry.Value
	}
	return values
}
