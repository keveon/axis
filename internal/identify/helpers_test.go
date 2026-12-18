package identify_test

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func metav1Object(namespace string, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: namespace, Name: name}
}

func metav1Duration(duration time.Duration) *metav1.Duration {
	return &metav1.Duration{Duration: duration}
}

func assertError(message string) error {
	return assertErrorType{message: message}
}

type assertErrorType struct {
	message string
}

func (err assertErrorType) Error() string {
	return err.message
}
