package event_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/keveon/axis/internal/event"
)

type recordingHandler struct {
	mu       sync.Mutex
	attempts int
	failures int
}

func (handler *recordingHandler) Handle(context.Context, event.Message) error {
	handler.mu.Lock()
	defer handler.mu.Unlock()
	handler.attempts++
	if handler.failures > 0 {
		handler.failures--
		return errors.New("write failed")
	}
	return nil
}

func TestRunRetriesAtLeastOnce(t *testing.T) {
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
		ID:        "message-1",
		Pipeline:  "pipeline",
		Topic:     "sensor.events",
		Payload:   []byte(`{}`),
		Timestamp: time.Now().UTC(),
	}
	if err := publisher.Publish(context.Background(), message); err != nil {
		t.Fatalf("publish: %v", err)
	}
	handler := &recordingHandler{failures: 2}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- event.Run(runCtx, consumer, handler, event.Options{
			Mode:           event.DeliveryModeAtLeastOnce,
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	attempts := 0
	for attempts != 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		handler.mu.Lock()
		attempts = handler.attempts
		handler.mu.Unlock()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	handler.mu.Lock()
	attempts = handler.attempts
	handler.mu.Unlock()
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRunDeadLettersAfterExhaustedRetries(t *testing.T) {
	system := event.NewMemorySystem()
	publisher, err := system.PublisherFor("sensor.events")
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	deadLetterPublisher, err := system.PublisherFor("sensor.dead")
	if err != nil {
		t.Fatalf("create dead letter publisher: %v", err)
	}
	consumer, err := system.ConsumerFor("sensor.events", "sink")
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	deadLetterConsumer, err := system.ConsumerFor("sensor.dead", "audit")
	if err != nil {
		t.Fatalf("create dead letter consumer: %v", err)
	}
	message := event.Message{ID: "message-1", Pipeline: "pipeline", Topic: "sensor.events", Payload: []byte(`{}`)}
	if err := publisher.Publish(context.Background(), message); err != nil {
		t.Fatalf("publish: %v", err)
	}
	handler := &recordingHandler{failures: 100}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- event.Run(runCtx, consumer, handler, event.Options{
			Mode:            event.DeliveryModeAtLeastOnce,
			MaxAttempts:     2,
			InitialBackoff:  time.Millisecond,
			MaxBackoff:      2 * time.Millisecond,
			DeadLetterTopic: "sensor.dead",
			Publisher:       deadLetterPublisher,
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	attempts := 0
	for attempts < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		handler.mu.Lock()
		attempts = handler.attempts
		handler.mu.Unlock()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	deadLetterCtx, deadLetterCancel := context.WithTimeout(context.Background(), time.Second)
	defer deadLetterCancel()
	delivery, err := deadLetterConsumer.Next(deadLetterCtx)
	if err != nil {
		t.Fatalf("next dead letter: %v", err)
	}
	if delivery.Message().Topic != "sensor.dead" {
		t.Fatalf("dead letter topic = %q, want sensor.dead", delivery.Message().Topic)
	}
}

func TestMemoryConsumerCloseReleasesTopic(t *testing.T) {
	system := event.NewMemorySystem()
	consumer, err := system.ConsumerFor("sensor.events", "sink")
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	if err := consumer.Close(); err != nil {
		t.Fatalf("close consumer: %v", err)
	}
	replacement, err := system.ConsumerFor("sensor.events", "replacement")
	if err != nil {
		t.Fatalf("create replacement consumer: %v", err)
	}
	if err := replacement.Close(); err != nil {
		t.Fatalf("close replacement consumer: %v", err)
	}
}

func TestMemoryPublisherRejectsMismatchedTopic(t *testing.T) {
	system := event.NewMemorySystem()
	publisher, err := system.PublisherFor("sensor.events")
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	message := event.Message{ID: "message-1", Pipeline: "pipeline", Topic: "other.topic", Payload: []byte(`{}`)}
	if err := publisher.Publish(context.Background(), message); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("publish mismatched message = %v, want topic mismatch", err)
	}
}

func TestConsumeOneAtMostOnceDropsWithoutDeadLetterTopic(t *testing.T) {
	system := event.NewMemorySystem()
	publisher, err := system.PublisherFor("sensor.events")
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	consumer, err := system.ConsumerFor("sensor.events", "sink")
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	message := event.Message{ID: "message-1", Pipeline: "pipeline", Topic: "sensor.events", Payload: []byte(`{}`)}
	if err := publisher.Publish(context.Background(), message); err != nil {
		t.Fatalf("publish: %v", err)
	}
	handler := event.HandlerFunc(func(context.Context, event.Message) error {
		return errors.New("write failed")
	})
	options := event.Options{Mode: event.DeliveryModeAtMostOnce}
	if err := event.ConsumeOne(context.Background(), consumer, handler, options); err != nil {
		t.Fatalf("consume at most once: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := consumer.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("next after drop = %v, want no redelivery", err)
	}
}

type relayTestStore struct {
	mu         sync.Mutex
	events     []event.Message
	fetchCalls int
	published  []string
}

func (store *relayTestStore) Insert(context.Context, pgx.Tx, []event.Message) error { return nil }
func (store *relayTestStore) FetchPending(context.Context, int) ([]event.Message, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.fetchCalls++
	return store.events, nil
}
func (store *relayTestStore) MarkPublished(_ context.Context, ids []string) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.published = append(store.published, ids...)
	store.events = nil
	return nil
}

type relayTestSystem struct{}

func (system relayTestSystem) ConsumerFor(string, string) (event.Consumer, error) {
	return nil, errors.New("not used")
}

func (system relayTestSystem) PublisherFor(topic string) (event.Publisher, error) {
	if topic == "sensor.persisted" {
		return relayTestPublisher{}, nil
	}
	return nil, errors.New("unsupported publisher topic")
}

type relayTestPublisher struct{}

func (publisher relayTestPublisher) Publish(_ context.Context, message event.Message) error {
	if message.ID == "bad-event" {
		return errors.New("publish failed")
	}
	return nil
}

type failingRelaySystem struct{}

func (system failingRelaySystem) ConsumerFor(string, string) (event.Consumer, error) {
	return nil, errors.New("not used")
}

func (system failingRelaySystem) PublisherFor(string) (event.Publisher, error) {
	return nil, errors.New("publisher unavailable")
}

func TestRelayKeepsRunningAfterFailedCycle(t *testing.T) {
	store := &relayTestStore{events: []event.Message{
		{ID: "event-1", Pipeline: "pipeline", Topic: "sensor.persisted", Payload: []byte(`{}`)},
	}}
	relay := &event.Relay{Store: store, System: failingRelaySystem{}, Interval: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := relay.Start(ctx); err != nil {
		t.Fatalf("relay exited with error: %v", err)
	}
	store.mu.Lock()
	calls := store.fetchCalls
	store.mu.Unlock()
	if calls < 2 {
		t.Fatalf("fetch calls = %d, want repeated retries", calls)
	}
}

func TestRelayPublishesPendingEvents(t *testing.T) {
	store := &relayTestStore{events: []event.Message{
		{ID: "event-2", Pipeline: "pipeline", Topic: "sensor.persisted", Payload: []byte(`{}`)},
		{ID: "event-1", Pipeline: "pipeline", Topic: "sensor.persisted", Payload: []byte(`{}`)},
	}}
	relay := &event.Relay{Store: store, System: relayTestSystem{}, BatchSize: 10}
	if err := relay.RelayOnce(context.Background()); err != nil {
		t.Fatalf("relay once: %v", err)
	}
	if len(store.published) != 2 || store.published[0] != "event-2" || store.published[1] != "event-1" {
		t.Fatalf("published IDs = %#v, want fetched order", store.published)
	}
}

func TestRelayDoesNotMarkUnpublishedEvent(t *testing.T) {
	store := &relayTestStore{events: []event.Message{
		{ID: "good-event", Pipeline: "pipeline", Topic: "sensor.persisted", Payload: []byte(`{}`)},
		{ID: "bad-event", Pipeline: "pipeline", Topic: "sensor.persisted", Payload: []byte(`{}`)},
	}}
	relay := &event.Relay{Store: store, System: relayTestSystem{}, BatchSize: 10}
	if err := relay.RelayOnce(context.Background()); err == nil {
		t.Fatal("failed publication unexpectedly succeeded")
	}
	if len(store.published) != 0 {
		t.Fatalf("published IDs = %#v, want none", store.published)
	}
	if len(store.events) != 2 {
		t.Fatalf("pending events = %d, want 2", len(store.events))
	}
}
