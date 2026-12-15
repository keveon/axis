package controller

import (
	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
)

func referenceGroup(apiGroup string) string {
	if apiGroup == "core" {
		return ""
	}
	return apiGroup
}

func sinkReference(sink *axisv1alpha1.SinkSpec) (axisv1alpha1.ObjectReference, bool) {
	switch sink.Type {
	case axisv1alpha1.SinkTypePostgreSQL:
		return sink.PostgreSQL.Database, true
	case axisv1alpha1.SinkTypeMySQL:
		return sink.MySQL.SecretRef, true
	case axisv1alpha1.SinkTypeHTTP:
		if sink.HTTP.SecretRef == nil {
			return axisv1alpha1.ObjectReference{}, false
		}
		return *sink.HTTP.SecretRef, true
	case axisv1alpha1.SinkTypeNATS:
		if sink.NATS.SecretRef == nil {
			return axisv1alpha1.ObjectReference{}, false
		}
		return *sink.NATS.SecretRef, true
	default:
		return axisv1alpha1.ObjectReference{}, false
	}
}
