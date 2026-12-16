package event

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	jetStreamSubjectPrefix = "axis."
	jetStreamStreamName    = "AXIS_EVENTS"
	jetStreamDedupeWindow  = 2 * time.Minute
)

// JetStreamSystem implements System with NATS JetStream streams and durable
// pull consumers.
type JetStreamSystem struct {
	connection *nats.Conn
	context    nats.JetStreamContext
}

// NewJetStreamSystem connects to NATS and creates the Axis event stream.
func NewJetStreamSystem(ctx context.Context, servers []string, credential *Cred) (*JetStreamSystem, error) {
	if len(servers) == 0 {
		return nil, errors.New("NATS server URL is required")
	}
	options := []nats.Option{nats.Name("axis-operator")}
	if credential != nil {
		options = append(options, nats.UserJWT(func() (string, error) { return credential.JWT, nil }, func([]byte) ([]byte, error) { return []byte(credential.Seed), nil }))
	}
	connection, err := nats.Connect(servers[0], options...)
	if err != nil {
		return nil, fmt.Errorf("connect NATS JetStream: %w", err)
	}
	system, err := NewJetStreamSystemFromConn(ctx, connection)
	if err != nil {
		connection.Close()
		return nil, err
	}
	return system, nil
}

// NewJetStreamSystemFromConn adopts an existing NATS connection.
func NewJetStreamSystemFromConn(ctx context.Context, connection *nats.Conn) (*JetStreamSystem, error) {
	if connection == nil {
		return nil, errors.New("NATS connection is required")
	}
	context, err := connection.JetStream(nats.Context(ctx))
	if err != nil {
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	_, err = context.StreamInfo(jetStreamStreamName)
	if errors.Is(err, nats.ErrStreamNotFound) {
		streamConfig := nats.StreamConfig{
			Name:        jetStreamStreamName,
			Description: "Axis parsed and persisted events",
			Subjects:    []string{jetStreamSubjectPrefix + ">"},
			Retention:   nats.LimitsPolicy,
		}
		_, err = context.AddStream(&streamConfig)
	}
	if err != nil {
		return nil, fmt.Errorf("create JetStream stream %s: %w", jetStreamStreamName, err)
	}
	return &JetStreamSystem{connection: connection, context: context}, nil
}

// PublisherFor creates a JetStream publisher for the Axis subject.
func (system *JetStreamSystem) PublisherFor(topic string) (Publisher, error) {
	subject, err := jetStreamSubject(topic)
	if err != nil {
		return nil, err
	}
	return &jetStreamPublisher{context: system.context, subject: subject}, nil
}

// ConsumerFor creates a durable ordered JetStream pull consumer.
func (system *JetStreamSystem) ConsumerFor(topic string, consumerName string) (Consumer, error) {
	subject, err := jetStreamSubject(topic)
	if err != nil {
		return nil, err
	}
	if consumerName == "" {
		return nil, errors.New("consumer name is required")
	}
	durableName, err := jetStreamConsumerName(consumerName)
	if err != nil {
		return nil, fmt.Errorf("create JetStream consumer %s: %w", consumerName, err)
	}
	consumerConfig := nats.ConsumerConfig{
		Durable:       durableName,
		FilterSubject: subject,
		AckPolicy:     nats.AckExplicitPolicy,
		DeliverPolicy: nats.DeliverAllPolicy,
	}
	_, err = system.context.AddConsumer(jetStreamStreamName, &consumerConfig)
	if err != nil {
		return nil, fmt.Errorf("create JetStream consumer %s: %w", consumerName, err)
	}
	subscription, err := system.context.PullSubscribe(subject, durableName, nats.BindStream(jetStreamStreamName))
	if err != nil {
		return nil, fmt.Errorf("subscribe JetStream consumer %s: %w", consumerName, err)
	}
	return &jetStreamConsumer{subscription: subscription}, nil
}

// Close drains the underlying NATS connection.
func (system *JetStreamSystem) Close() error {
	if system == nil || system.connection == nil {
		return nil
	}
	system.connection.Close()
	return nil
}

type jetStreamPublisher struct {
	context nats.JetStreamContext
	subject string
}

func (publisher *jetStreamPublisher) Publish(_ context.Context, message Message) error {
	if err := message.Validate(); err != nil {
		return fmt.Errorf("validate JetStream message: %w", err)
	}
	payload, err := encodeJetStreamMessage(message)
	if err != nil {
		return err
	}
	id := message.IdempotencyKey
	if id == "" {
		id = message.ID
	}
	_, err = publisher.context.Publish(publisher.subject, payload, nats.MsgId(id))
	if err != nil {
		return fmt.Errorf("publish JetStream message %s: %w", message.ID, err)
	}
	return nil
}

type jetStreamConsumer struct {
	subscription *nats.Subscription
}

func (consumer *jetStreamConsumer) Next(ctx context.Context) (Delivery, error) {
	messages, err := consumer.subscription.Fetch(1, nats.Context(ctx))
	if err != nil {
		return nil, err
	}
	if len(messages) != 1 {
		return nil, fmt.Errorf("JetStream returned %d messages, want 1", len(messages))
	}
	return &jetStreamDelivery{message: messages[0]}, nil
}

func (consumer *jetStreamConsumer) Close() error {
	if consumer == nil || consumer.subscription == nil {
		return nil
	}
	return consumer.subscription.Unsubscribe()
}

type jetStreamDelivery struct {
	message *nats.Msg
}

func (delivery *jetStreamDelivery) Message() Message {
	message, err := decodeJetStreamMessage(delivery.message.Data)
	if err != nil {
		return Message{ID: delivery.message.Subject, Payload: delivery.message.Data, Topic: delivery.message.Subject}
	}
	return message
}

func (delivery *jetStreamDelivery) Ack(_ context.Context) error { return delivery.message.AckSync() }
func (delivery *jetStreamDelivery) Nak(_ context.Context) error { return delivery.message.Nak() }

// Cred carries NATS credential material for JetStream connections.
type Cred struct {
	JWT  string
	Seed string
}

var jetStreamTopicPattern = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)

type jetStreamEnvelope struct {
	Message Message `json:"message"`
}

func jetStreamSubject(topic string) (string, error) {
	if topic == "" || !jetStreamTopicPattern.MatchString(topic) {
		return "", fmt.Errorf("invalid JetStream topic %q", topic)
	}
	return jetStreamSubjectPrefix + topic, nil
}

func jetStreamConsumerName(consumerName string) (string, error) {
	if consumerName == "" {
		return "", errors.New("JetStream consumer name is required")
	}
	if len(consumerName) > 224 {
		return "", errors.New("JetStream consumer name is too long")
	}
	return consumerName, nil
}

func encodeJetStreamMessage(message Message) ([]byte, error) {
	payload, err := json.Marshal(jetStreamEnvelope{Message: message})
	if err != nil {
		return nil, fmt.Errorf("encode JetStream message %s: %w", message.ID, err)
	}
	return payload, nil
}

func decodeJetStreamMessage(payload []byte) (Message, error) {
	var envelope jetStreamEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return Message{}, fmt.Errorf("decode JetStream message: %w", err)
	}
	if err := envelope.Message.Validate(); err != nil {
		return Message{}, fmt.Errorf("decode JetStream message: %w", err)
	}
	return envelope.Message, nil
}
