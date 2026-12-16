package event

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type memoryMessage struct {
	message Message
}

type memoryConsumer struct {
	name        string
	queue       *memoryQueue
	cursor      int
	closed      bool
	closeOnce   sync.Once
	mu          sync.Mutex
	condition   *sync.Cond
	nakMessages []memoryMessage
}

type memoryQueue struct {
	topic      string
	mu         sync.Mutex
	messages   []memoryMessage
	subscriber *memoryConsumer
}

// MemorySystem is the deterministic event system used by unit tests and
// deployments without NATS.
type MemorySystem struct {
	mu     sync.Mutex
	queues map[string]*memoryQueue
}

// NewMemorySystem creates an in-memory event system.
func NewMemorySystem() *MemorySystem {
	return &MemorySystem{queues: make(map[string]*memoryQueue)}
}

func (system *MemorySystem) queue(topic string) *memoryQueue {
	system.mu.Lock()
	defer system.mu.Unlock()
	queue := system.queues[topic]
	if queue == nil {
		queue = &memoryQueue{topic: topic}
		system.queues[topic] = queue
	}
	return queue
}

// PublisherFor returns a publisher for the topic.
func (system *MemorySystem) PublisherFor(topic string) (Publisher, error) {
	if topic == "" {
		return nil, errors.New("topic is required")
	}
	return memoryPublisher{system: system, topic: topic}, nil
}

// ConsumerFor returns a durable, ordered consumer. Topic and consumer name
// uniquely identify the cursor.
func (system *MemorySystem) ConsumerFor(topic string, consumerName string) (Consumer, error) {
	if topic == "" {
		return nil, errors.New("topic is required")
	}
	if consumerName == "" {
		return nil, errors.New("consumer name is required")
	}
	queue := system.queue(topic)
	queue.mu.Lock()
	if queue.subscriber != nil {
		queue.mu.Unlock()
		return nil, fmt.Errorf("memory consumer %q already exists for topic %q", consumerName, topic)
	}
	consumer := &memoryConsumer{name: consumerName, queue: queue}
	consumer.condition = sync.NewCond(&consumer.mu)
	queue.subscriber = consumer
	queue.mu.Unlock()
	return consumer, nil
}

type memoryPublisher struct {
	system *MemorySystem
	topic  string
}

func (publisher memoryPublisher) Publish(_ context.Context, message Message) error {
	if err := message.Validate(); err != nil {
		return fmt.Errorf("validate message: %w", err)
	}
	if message.Timestamp.IsZero() {
		message.Timestamp = time.Now().UTC()
	}
	if message.Topic == "" {
		message.Topic = publisher.topic
	} else if message.Topic != publisher.topic {
		return fmt.Errorf("message topic %q does not match publisher topic %q", message.Topic, publisher.topic)
	}
	queue := publisher.system.queue(message.Topic)
	queue.mu.Lock()
	defer queue.mu.Unlock()
	queue.messages = append(queue.messages, memoryMessage{message: message})
	if queue.subscriber != nil {
		queue.subscriber.condition.Signal()
	}
	return nil
}

func (consumer *memoryConsumer) Next(ctx context.Context) (Delivery, error) {
	if consumer == nil {
		return nil, errors.New("memory consumer is nil")
	}
	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	for {
		if consumer.closed {
			return nil, ErrConsumerClosed
		}
		if consumer.cursor < len(consumer.queue.messages) {
			record := consumer.queue.messages[consumer.cursor]
			consumer.cursor++
			return &memoryDelivery{consumer: consumer, record: record}, nil
		}
		if len(consumer.nakMessages) > 0 {
			record := consumer.nakMessages[0]
			consumer.nakMessages = consumer.nakMessages[1:]
			return &memoryDelivery{consumer: consumer, record: record}, nil
		}
		if err := waitForSignal(ctx, consumer.condition); err != nil {
			return nil, err
		}
	}
}

func (consumer *memoryConsumer) Close() error {
	if consumer == nil {
		return nil
	}
	consumer.closeOnce.Do(func() {
		consumer.mu.Lock()
		consumer.closed = true
		consumer.queue.mu.Lock()
		consumer.queue.subscriber = nil
		consumer.queue.mu.Unlock()
		consumer.condition.Broadcast()
		consumer.mu.Unlock()
	})
	return nil
}

func (consumer *memoryConsumer) requeue(record memoryMessage) {
	consumer.nakMessages = append(consumer.nakMessages, record)
	consumer.condition.Signal()
}

type memoryDelivery struct {
	consumer *memoryConsumer
	record   memoryMessage
	acked    bool
	nakOnce  sync.Once
}

func (delivery *memoryDelivery) Message() Message {
	return delivery.record.message
}

func (delivery *memoryDelivery) Ack(context.Context) error {
	delivery.acked = true
	return nil
}

func (delivery *memoryDelivery) Nak(context.Context) error {
	delivery.nakOnce.Do(func() {
		delivery.consumer.requeue(delivery.record)
	})
	return nil
}
