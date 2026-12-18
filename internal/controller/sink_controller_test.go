package controller

import (
	"context"
	"os"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func TestSinkReconciler(t *testing.T) {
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

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-credentials", Namespace: "axis-test"}}
	if err := reconcilers.client.Create(ctx, secret); err != nil {
		t.Fatalf("create Secret: %v", err)
	}

	t.Run("PostgreSQL deploys a workload with its own ServiceAccount and Role", func(t *testing.T) {
		sink := &axisv1alpha1.Sink{
			ObjectMeta: metav1.ObjectMeta{Name: "history", Namespace: "axis-test"},
			Spec: axisv1alpha1.SinkSpec{
				Type:           axisv1alpha1.SinkTypePostgreSQL,
				SourceTopic:    ptrTo("axis.axis-test.sl651.nwjc"),
				PublishesTopic: ptrTo("axis.axis-test.sl651.nwjc.persisted"),
				PostgreSQL: &axisv1alpha1.PostgreSQLSinkSpec{
					Database: axisv1alpha1.ObjectReference{APIGroup: "postgresql.cnpg.io", Kind: "Database", Name: "history"},
					SecretRef: &axisv1alpha1.ObjectReference{
						APIGroup: "core", Kind: "Secret", Name: "db-credentials",
					},
				},
				Delivery: &axisv1alpha1.DeliverySpec{DeadLetterTopic: ptrTo("axis.axis-test.history.failed")},
			},
		}
		if err := reconcilers.client.Create(ctx, sink); err != nil {
			t.Fatalf("create Sink: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "history"}
		reconcileOnce(t, ctx, reconcilers.sink, key)

		deployment := getDeployment(t, ctx, reconcilers.client, "axis-test", "history")
		if deployment.Spec.Template.Spec.ServiceAccountName != "history" {
			t.Errorf("ServiceAccountName = %q, want history", deployment.Spec.Template.Spec.ServiceAccountName)
		}
		if !isOwnedBy(t, &deployment, sink) {
			t.Error("Sink Deployment is not owned by the Sink")
		}

		var serviceAccount corev1.ServiceAccount
		if err := reconcilers.client.Get(ctx, key, &serviceAccount); err != nil {
			t.Fatalf("get ServiceAccount: %v", err)
		}

		var role rbacv1.Role
		if err := reconcilers.client.Get(ctx, key, &role); err != nil {
			t.Fatalf("get Role: %v", err)
		}
		if len(role.Rules) != 1 || len(role.Rules[0].ResourceNames) != 1 || role.Rules[0].ResourceNames[0] != "history" {
			t.Errorf("Role rules = %+v, want a single rule scoped to the Sink name", role.Rules)
		}
		if resources := role.Rules[0].Resources; len(resources) != 1 || resources[0] != "sinks/status" {
			t.Errorf("Role resources = %v, want sinks/status", resources)
		}

		var roleBinding rbacv1.RoleBinding
		if err := reconcilers.client.Get(ctx, key, &roleBinding); err != nil {
			t.Fatalf("get RoleBinding: %v", err)
		}
		if len(roleBinding.Subjects) != 1 || roleBinding.Subjects[0].Name != "history" || roleBinding.Subjects[0].Namespace != "axis-test" {
			t.Errorf("RoleBinding subjects = %v", roleBinding.Subjects)
		}

		var after axisv1alpha1.Sink
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Sink: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			SinkTargetResolvedCondition: metav1.ConditionTrue,
			SinkRunningCondition:        metav1.ConditionFalse,
		})
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, SinkStartingReason)
	})

	t.Run("a missing Secret blocks deployment", func(t *testing.T) {
		sink := &axisv1alpha1.Sink{
			ObjectMeta: metav1.ObjectMeta{Name: "nosecret", Namespace: "axis-test"},
			Spec: axisv1alpha1.SinkSpec{
				Type:           axisv1alpha1.SinkTypePostgreSQL,
				SourceTopic:    ptrTo("axis.axis-test.sl651.nwjc"),
				PublishesTopic: ptrTo("axis.axis-test.sl651.nwjc.persisted"),
				PostgreSQL: &axisv1alpha1.PostgreSQLSinkSpec{
					Database:  axisv1alpha1.ObjectReference{APIGroup: "postgresql.cnpg.io", Kind: "Database", Name: "history"},
					SecretRef: &axisv1alpha1.ObjectReference{APIGroup: "core", Kind: "Secret", Name: "absent"},
				},
				Delivery: &axisv1alpha1.DeliverySpec{DeadLetterTopic: ptrTo("axis.axis-test.nosecret.failed")},
			},
		}
		if err := reconcilers.client.Create(ctx, sink); err != nil {
			t.Fatalf("create Sink: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "nosecret"}
		reconcileOnce(t, ctx, reconcilers.sink, key)
		var after axisv1alpha1.Sink
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Sink: %v", err)
		}
		assertConditions(t, ctx, reconcilers.client, after.Status.Conditions, after.Generation, map[string]metav1.ConditionStatus{
			SinkTargetResolvedCondition: metav1.ConditionFalse,
		})
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, SinkSecretNotFoundReason)
		var orphan appsv1.Deployment
		if err := reconcilers.client.Get(ctx, key, &orphan); err == nil {
			t.Fatal("Sink Deployment exists although the Secret is missing")
		}
	})

	t.Run("unimplemented types report SinkTypeNotImplemented and deploy nothing", func(t *testing.T) {
		sink := &axisv1alpha1.Sink{
			ObjectMeta: metav1.ObjectMeta{Name: "webhook", Namespace: "axis-test"},
			Spec: axisv1alpha1.SinkSpec{
				Type:        axisv1alpha1.SinkTypeHTTP,
				SourceTopic: ptrTo("axis.axis-test.sl651.nwjc"),
				HTTP:        &axisv1alpha1.HTTPSinkSpec{URL: "https://example.invalid/hook"},
			},
		}
		if err := reconcilers.client.Create(ctx, sink); err != nil {
			t.Fatalf("create Sink: %v", err)
		}
		key := types.NamespacedName{Namespace: "axis-test", Name: "webhook"}
		reconcileOnce(t, ctx, reconcilers.sink, key)
		var after axisv1alpha1.Sink
		if err := reconcilers.client.Get(ctx, key, &after); err != nil {
			t.Fatalf("get Sink: %v", err)
		}
		assertReady(t, after.Status.Conditions, metav1.ConditionFalse, SinkTypeNotImplementedReason)
		var orphan appsv1.Deployment
		if err := reconcilers.client.Get(ctx, key, &orphan); err == nil {
			t.Fatal("Deployment exists for an unimplemented sink type")
		}
	})
}
