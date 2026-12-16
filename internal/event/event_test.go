package event_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/keveon/axis/internal/event"
)

func jsonPayload(value string) []byte {
	return []byte(`{"value":"` + value + `"}`)
}

func TestMemorySystemPublishAndConsume(t *testing.T) {
	system := event.NewMemorySystem()
	publisher, err := system.PublisherFor("sensor.events")
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	consumer, err := system.ConsumerFor("sensor.events", "sink")
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	message := event.Message{
		ID:             "message-1",
		Pipeline:       "sensor-ingest",
		Sink:           "local-history",
		Topic:          "sensor.events",
		Payload:        jsonPayload("ok"),
		IdempotencyKey: "sensor-ingest-message-1",
	}
	if err := publisher.Publish(context.Background(), message); err != nil {
		t.Fatalf("publish: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	delivery, err := consumer.Next(ctx)
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	if delivery.Message().ID != message.ID {
		t.Fatalf("message ID = %q, want %q", delivery.Message().ID, message.ID)
	}
	if err := delivery.Ack(ctx); err != nil {
		t.Fatalf("ack: %v", err)
	}
	if err := consumer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := consumer.Next(ctx); !errors.Is(err, event.ErrConsumerClosed) {
		t.Fatalf("next after close = %v, want %v", err, event.ErrConsumerClosed)
	}
}

func TestMemorySystemInvalidMessage(t *testing.T) {
	system := event.NewMemorySystem()
	publisher, err := system.PublisherFor("sensor.events")
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	invalid := event.Message{ID: "invalid", Pipeline: "pipeline", Topic: "sensor.events", Payload: []byte("not-json")}
	if err := publisher.Publish(context.Background(), invalid); err == nil {
		t.Fatal("invalid payload unexpectedly accepted")
	}
}
