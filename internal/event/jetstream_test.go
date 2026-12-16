package event_test

import (
	"context"
	"testing"

	"github.com/keveon/axis/internal/event"
)

func TestJetStreamSubjectValidation(t *testing.T) {
	if _, err := event.NewJetStreamSystem(context.Background(), nil, nil); err == nil {
		t.Fatal("missing server unexpectedly accepted")
	}
}
