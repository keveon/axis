package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func TestSinkReference(t *testing.T) {
	secretReference := axisv1alpha1.ObjectReference{
		APIGroup: "core",
		Kind:     "Secret",
		Name:     "credentials",
	}
	databaseReference := axisv1alpha1.ObjectReference{
		APIGroup: "postgresql.cnpg.io",
		Kind:     "Database",
		Name:     "history",
	}
	tests := []struct {
		name   string
		sink   *axisv1alpha1.SinkSpec
		want   axisv1alpha1.ObjectReference
		wantOK bool
	}{
		{
			name:   "postgresql",
			sink:   &axisv1alpha1.SinkSpec{Type: axisv1alpha1.SinkTypePostgreSQL, PostgreSQL: &axisv1alpha1.PostgreSQLSinkSpec{Database: databaseReference}},
			want:   databaseReference,
			wantOK: true,
		},
		{
			name:   "mysql",
			sink:   &axisv1alpha1.SinkSpec{Type: axisv1alpha1.SinkTypeMySQL, MySQL: &axisv1alpha1.MySQLSinkSpec{SecretRef: secretReference}},
			want:   secretReference,
			wantOK: true,
		},
		{
			name:   "http without secret",
			sink:   &axisv1alpha1.SinkSpec{Type: axisv1alpha1.SinkTypeHTTP, HTTP: &axisv1alpha1.HTTPSinkSpec{URL: "https://example.invalid"}},
			wantOK: false,
		},
		{
			name: "nats with secret",
			sink: &axisv1alpha1.SinkSpec{
				Type: axisv1alpha1.SinkTypeNATS,
				NATS: &axisv1alpha1.NATSSinkSpec{
					URL:       "nats://nats:4222",
					Topic:     "sensor",
					SecretRef: &secretReference,
				},
			},
			want:   secretReference,
			wantOK: true,
		},
		{
			name:   "unknown",
			sink:   &axisv1alpha1.SinkSpec{},
			wantOK: false,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got, ok := sinkReference(testCase.sink)
			if ok != testCase.wantOK {
				t.Fatalf("valid = %t, want %t", ok, testCase.wantOK)
			}
			if ok && got != testCase.want {
				t.Fatalf("reference = %#v, want %#v", got, testCase.want)
			}
		})
	}
}

func TestReferenceNamespace(t *testing.T) {
	empty := ""
	named := "vendor"
	if got := referenceNamespace("axis", nil); got != "axis" {
		t.Fatalf("namespace = %q, want %q", got, "axis")
	}
	if got := referenceNamespace("axis", &empty); got != "" {
		t.Fatalf("namespace = %q, want %q", got, "")
	}
	if got := referenceNamespace("axis", &named); got != "vendor" {
		t.Fatalf("namespace = %q, want %q", got, "vendor")
	}
}

func TestValidRouteKind(t *testing.T) {
	for _, kind := range []string{"TCPRoute", "UDPRoute", "HTTPRoute", "TLSRoute"} {
		if !validRouteKind(axisv1alpha1.GatewayGroup, kind) {
			t.Fatalf("kind %s should be valid", kind)
		}
	}
	if validRouteKind(axisv1alpha1.GatewayGroup, "GRPCRoute") {
		t.Fatal("GRPCRoute should be invalid")
	}
	if validRouteKind("example.com", "TCPRoute") {
		t.Fatal("non-Gateway API group should be invalid")
	}
}

func TestStatusEqual(t *testing.T) {
	left := axisv1alpha1.ProtocolStatus{
		Conditions: []metav1.Condition{{Type: ConditionReady, Status: metav1.ConditionTrue}},
	}
	right := left.DeepCopy()
	if !statusEqual(left, *right) {
		t.Fatal("equal statuses were reported as different")
	}
	right.Conditions[0].Status = metav1.ConditionFalse
	if statusEqual(left, *right) {
		t.Fatal("different statuses were reported as equal")
	}
}

func TestReadyCondition(t *testing.T) {
	generation := int64(3)
	ready := readyCondition([]metav1.Condition{
		{Type: "RulesValid", Status: metav1.ConditionTrue, Reason: "RulesValid", Message: "valid"},
		{Type: "ParserResolved", Status: metav1.ConditionFalse, Reason: "ParserNotFound", Message: "not found"},
	}, generation, "ready")
	if ready.Type != ConditionReady || ready.Status != metav1.ConditionFalse || ready.Reason != "ParserNotFound" || ready.Message != "not found" {
		t.Fatalf("ready = %#v, want failed Ready inherited from ParserResolved", ready)
	}
	if ready.ObservedGeneration != generation {
		t.Fatalf("observedGeneration = %d, want %d", ready.ObservedGeneration, generation)
	}
}

func TestConditionBuilderPreservesTransitionTime(t *testing.T) {
	transition := metav1.NewTime(time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC))
	current := []metav1.Condition{{
		Type:               ProtocolRulesValidCondition,
		Status:             metav1.ConditionTrue,
		Reason:             ProtocolRulesValidReason,
		Message:            "all identification rules compiled",
		ObservedGeneration: 1,
		LastTransitionTime: transition,
	}}

	unchanged := newConditionBuilder(2, current)
	unchanged.set(ProtocolRulesValidCondition, metav1.ConditionTrue, ProtocolRulesValidReason, "all identification rules compiled")
	condition := findCondition(unchanged.conditions, ProtocolRulesValidCondition)
	if condition == nil {
		t.Fatal("RulesValid condition missing")
	}
	if condition.ObservedGeneration != 2 {
		t.Fatalf("observedGeneration = %d, want 2", condition.ObservedGeneration)
	}
	if !condition.LastTransitionTime.Equal(&transition) {
		t.Fatalf("LastTransitionTime = %s, want %s preserved for unchanged status", condition.LastTransitionTime, transition)
	}

	changed := newConditionBuilder(3, current)
	changed.set(ProtocolRulesValidCondition, metav1.ConditionFalse, ProtocolRulesInvalidReason, "invalid")
	condition = findCondition(changed.conditions, ProtocolRulesValidCondition)
	if condition.LastTransitionTime.Equal(&transition) {
		t.Fatalf("LastTransitionTime = %s, want it updated for changed status", condition.LastTransitionTime)
	}
}
