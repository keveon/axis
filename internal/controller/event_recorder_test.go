package controller

import (
	"k8s.io/client-go/tools/record"
)

func newTestEventRecorder() record.EventRecorder {
	return record.NewFakeRecorder(100)
}
