package controller

import (
	"fmt"
	"reflect"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConditionReady = "Ready"
)

type conditionBuilder struct {
	observedGeneration int64
	conditions         []metav1.Condition
}

// newConditionBuilder seeds the builder with the current non-Ready conditions
// so LastTransitionTime is preserved when a condition's status is unchanged.
func newConditionBuilder(observedGeneration int64, current []metav1.Condition) *conditionBuilder {
	builder := &conditionBuilder{observedGeneration: observedGeneration}
	for _, condition := range current {
		if condition.Type == ConditionReady {
			continue
		}
		builder.conditions = append(builder.conditions, condition)
	}
	return builder
}

func (builder *conditionBuilder) set(
	conditionType string,
	status metav1.ConditionStatus,
	reason string,
	messageFormat string,
	messageArguments ...any,
) {
	builder.setCondition(metav1.Condition{
		Type:    conditionType,
		Status:  status,
		Reason:  reason,
		Message: fmt.Sprintf(messageFormat, messageArguments...),
	})
}

func (builder *conditionBuilder) setCondition(condition metav1.Condition) {
	condition.ObservedGeneration = builder.observedGeneration
	setStatusCondition(&builder.conditions, condition)
}

// trueCondition reports whether a condition has been set to True.
func (builder *conditionBuilder) trueCondition(conditionType string) bool {
	condition := findCondition(builder.conditions, conditionType)
	return condition != nil && condition.Status == metav1.ConditionTrue
}

func setStatusCondition(conditions *[]metav1.Condition, condition metav1.Condition) {
	now := metav1.Now()
	existing := findCondition(*conditions, condition.Type)
	if existing == nil {
		condition.LastTransitionTime = now
		*conditions = append(*conditions, condition)
		return
	}

	condition.LastTransitionTime = existing.LastTransitionTime
	if condition.Status != existing.Status {
		condition.LastTransitionTime = now
	}
	*existing = condition
}

func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for index := range conditions {
		if conditions[index].Type == conditionType {
			return &conditions[index]
		}
	}
	return nil
}

func readyCondition(conditions []metav1.Condition, observedGeneration int64, message string) metav1.Condition {
	ready := metav1.Condition{
		Type:               ConditionReady,
		Status:             metav1.ConditionTrue,
		Reason:             "Reconciled",
		Message:            message,
		ObservedGeneration: observedGeneration,
	}
	for _, condition := range conditions {
		if condition.Type == ConditionReady {
			continue
		}
		if condition.Status != metav1.ConditionTrue {
			ready.Status = metav1.ConditionFalse
			ready.Reason = condition.Reason
			ready.Message = condition.Message
			break
		}
	}
	return ready
}

// statusEqual reports whether two status values are identical. It is used to
// skip status patches that would change nothing and to ignore Deployment
// updates that only touched metadata.
func statusEqual[T any](current T, desired T) bool {
	return reflect.DeepEqual(current, desired)
}
