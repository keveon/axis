package event

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

const (
	// DeliveryModeAtLeastOnce retries failed handler invocations.
	DeliveryModeAtLeastOnce = "AtLeastOnce"
	// DeliveryModeAtMostOnce drops failed handler invocations.
	DeliveryModeAtMostOnce = "AtMostOnce"
)

var ErrDeliveryFailed = errors.New("event delivery failed")

// Message is the unit moved through an Axis event topic.
type Message struct {
	ID             string
	Pipeline       string
	Sink           string
	Topic          string
	Payload        json.RawMessage
	Timestamp      time.Time
	IdempotencyKey string
}

// Validate ensures messages are routable and have valid payloads.
func (message Message) Validate() error {
	if message.ID == "" {
		return errors.New("message id is required")
	}
	if message.Pipeline == "" {
		return errors.New("message pipeline is required")
	}
	if message.Topic == "" {
		return errors.New("message topic is required")
	}
	if !json.Valid(message.Payload) {
		return errors.New("message payload must be valid JSON")
	}
	return nil
}

// Publisher durably sends one message to its declared topic.
type Publisher interface {
	Publish(ctx context.Context, message Message) error
}

// Consumer supplies ordered deliveries from one topic.
type Consumer interface {
	Next(ctx context.Context) (Delivery, error)
	Close() error
}

// Delivery couples a message with explicit acknowledgement operations.
type Delivery interface {
	Message() Message
	Ack(ctx context.Context) error
	Nak(ctx context.Context) error
}

// System creates publishers and durable consumers for a deployment.
type System interface {
	PublisherFor(topic string) (Publisher, error)
	ConsumerFor(topic string, consumerName string) (Consumer, error)
}

// Handler processes one message. Returning an error triggers the configured
// delivery policy.
type Handler interface {
	Handle(ctx context.Context, message Message) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, message Message) error

// Handle calls the wrapped function.
func (handler HandlerFunc) Handle(ctx context.Context, message Message) error {
	return handler(ctx, message)
}

// Options controls delivery mode, retries, timeout and dead-lettering.
type Options struct {
	Mode            string
	MaxAttempts     int
	InitialBackoff  time.Duration
	MaxBackoff      time.Duration
	Timeout         time.Duration
	DeadLetterTopic string
	Publisher       Publisher
	Metrics         *Metrics
}

func (options Options) normalized() Options {
	if options.Mode == "" {
		options.Mode = DeliveryModeAtLeastOnce
	}
	if options.MaxAttempts <= 0 {
		options.MaxAttempts = 5
	}
	if options.InitialBackoff <= 0 {
		options.InitialBackoff = 100 * time.Millisecond
	}
	if options.MaxBackoff <= 0 {
		options.MaxBackoff = 10 * time.Second
	}
	return options
}

func deliveryTimeout(options Options) time.Duration {
	if options.Timeout > 0 {
		return options.Timeout
	}
	return 30 * time.Second
}

func backoff(options Options, attempt int) time.Duration {
	delay := options.InitialBackoff << max(attempt-1, 0)
	return min(delay, options.MaxBackoff)
}
