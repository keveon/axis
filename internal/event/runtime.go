package event

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrConsumerClosed is returned when Next is called after Close.
var ErrConsumerClosed = errors.New("event consumer is closed")

// waitForSignal allows context cancellation while waiting for a memory queue
// signal. The caller holds the condition's mutex.
func waitForSignal(ctx context.Context, condition *sync.Cond) error {
	signal := make(chan struct{})
	go func() {
		condition.L.Lock()
		condition.Wait()
		condition.L.Unlock()
		close(signal)
	}()
	select {
	case <-signal:
		return nil
	case <-ctx.Done():
		condition.Broadcast()
		return ctx.Err()
	}
}

// consume attempts the handler once and acknowledges success.
func consume(ctx context.Context, delivery Delivery, handler Handler, options Options) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timeout := deliveryTimeout(options)
	handlerCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := handler.Handle(handlerCtx, delivery.Message()); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %w", ErrDeliveryFailed, err)
	}
	return delivery.Ack(ctx)
}

// ConsumeOne retrieves, processes and acknowledges exactly one message.
func ConsumeOne(ctx context.Context, consumer Consumer, handler Handler, options Options) error {
	delivery, err := consumer.Next(ctx)
	if err != nil {
		return err
	}
	return deliverWithRetries(ctx, delivery, handler, options)
}

// Run consumes messages until the context is cancelled.
func Run(ctx context.Context, consumer Consumer, handler Handler, options Options) error {
	options = options.normalized()
	for {
		delivery, err := consumer.Next(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, ErrConsumerClosed) {
				return nil
			}
			return err
		}
		if err := deliverWithRetries(ctx, delivery, handler, options); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return err
		}
	}
}

// deliverWithRetries applies the delivery policy to one message.
func deliverWithRetries(
	ctx context.Context,
	delivery Delivery,
	handler Handler,
	options Options,
) error {
	options = options.normalized()
	var lastErr error
	for attempt := 1; attempt <= options.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			nakWithoutCancel(delivery)
			return err
		}
		lastErr = consume(ctx, delivery, handler, options)
		if lastErr == nil {
			return nil
		}
		if errors.Is(lastErr, context.Canceled) || errors.Is(lastErr, context.DeadlineExceeded) {
			nakWithoutCancel(delivery)
			return lastErr
		}
		if options.Metrics != nil {
			options.Metrics.HandlerFailures.WithLabelValues(
				delivery.Message().Pipeline,
				delivery.Message().Topic,
			).Inc()
		}
		if options.Mode != DeliveryModeAtLeastOnce || attempt >= options.MaxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			nakWithoutCancel(delivery)
			return ctx.Err()
		case <-time.After(backoff(options, attempt)):
		}
	}
	return deadLetter(ctx, delivery, delivery.Message(), options, lastErr)
}

// nakWithoutCancel requeues the delivery when the consumer is shutting down.
// The acknowledgement context is already cancelled, so it must not be reused.
func nakWithoutCancel(delivery Delivery) {
	_ = delivery.Nak(context.WithoutCancel(context.Background()))
}

// deadLetter routes exhausted messages to the configured topic and acks the
// original delivery.
func deadLetter(
	ctx context.Context,
	delivery Delivery,
	message Message,
	options Options,
	handlerErr error,
) error {
	if options.Mode == DeliveryModeAtMostOnce {
		if options.DeadLetterTopic != "" && options.Publisher != nil {
			if err := publishDeadLetter(ctx, delivery.Message(), options); err != nil {
				return err
			}
		}
		if err := delivery.Ack(ctx); err != nil {
			return fmt.Errorf("acknowledge at most once message %s: %w", message.ID, err)
		}
		return nil
	}
	if message.Topic != options.DeadLetterTopic {
		if options.DeadLetterTopic == "" {
			return fmt.Errorf("message %s exhausted delivery attempts and no dead letter topic is configured: %w", message.ID, handlerErr)
		}
		if options.Publisher == nil {
			return fmt.Errorf("message %s exhausted delivery attempts and no dead letter publisher is configured: %w", message.ID, handlerErr)
		}
		if err := publishDeadLetter(ctx, message, options); err != nil {
			return err
		}
	}
	if err := delivery.Ack(ctx); err != nil {
		return fmt.Errorf("acknowledge dead letter message %s: %w", message.ID, err)
	}
	return nil
}

func publishDeadLetter(ctx context.Context, message Message, options Options) error {
	deadMessage := message
	deadMessage.Topic = options.DeadLetterTopic
	deadMessage.IdempotencyKey = message.ID
	if err := options.Publisher.Publish(ctx, deadMessage); err != nil {
		return fmt.Errorf("publish dead letter message %s: %w", message.ID, err)
	}
	if options.Metrics != nil {
		options.Metrics.DeadLetters.WithLabelValues(
			message.Pipeline,
			message.Topic,
			options.DeadLetterTopic,
		).Inc()
	}
	return nil
}
