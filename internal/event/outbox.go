package event

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// OutboxStore writes events in a business transaction and relays pending
// events durably.
type OutboxStore interface {
	Insert(ctx context.Context, tx pgx.Tx, events []Message) error
	FetchPending(ctx context.Context, limit int) ([]Message, error)
	MarkPublished(ctx context.Context, ids []string) error
}

// OutboxEventNames mirrors the durable columns used by relay operations.
const outboxEventNames = `id, pipeline_name, sink_name, topic_name, payload, idempotency_key, created_at`

// PgxOutboxStore implements the outbox contract with pgx.
type PgxOutboxStore struct {
	pool *pgxpool.Pool
	now  func() time.Time
}

// NewPgxOutboxStore creates a store backed by a PostgreSQL connection pool.
func NewPgxOutboxStore(pool *pgxpool.Pool) *PgxOutboxStore {
	return &PgxOutboxStore{pool: pool, now: time.Now}
}

// EnsureSchema idempotently creates the outbox table used by manager startup.
func (store *PgxOutboxStore) EnsureSchema(ctx context.Context) error {
	if store == nil || store.pool == nil {
		return errors.New("outbox store requires a PostgreSQL pool")
	}
	_, err := store.pool.Exec(ctx, `
CREATE TABLE IF NOT EXISTS axis_outbox_events (
  id TEXT PRIMARY KEY,
  pipeline_name TEXT NOT NULL,
  sink_name TEXT NOT NULL,
  topic_name TEXT NOT NULL,
  payload JSONB NOT NULL,
  idempotency_key TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS axis_outbox_events_unpublished_order
  ON axis_outbox_events (pipeline_name, sink_name, created_at, id)
  WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS axis_outbox_events_pending
  ON axis_outbox_events (pipeline_name, sink_name, created_at, id)
  WHERE published_at IS NULL;
`)
	if err != nil {
		return fmt.Errorf("ensure Axis outbox schema: %w", err)
	}
	return nil
}

// Insert appends events in the same transaction as the sink's data write.
func (store *PgxOutboxStore) Insert(ctx context.Context, tx pgx.Tx, events []Message) error {
	if store == nil {
		return errors.New("outbox store is nil")
	}
	if tx == nil {
		return errors.New("outbox insert requires a PostgreSQL transaction")
	}
	for index := range events {
		message := events[index]
		if message.ID == "" {
			message.ID = uuid.NewString()
			events[index] = message
		}
		if err := message.Validate(); err != nil {
			return fmt.Errorf("validate outbox event: %w", err)
		}
		if message.Timestamp.IsZero() {
			message.Timestamp = store.now().UTC()
			events[index] = message
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO axis_outbox_events
  (id, pipeline_name, sink_name, topic_name, payload, idempotency_key, created_at)
VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)`,
			message.ID, message.Pipeline, message.Sink, message.Topic,
			[]byte(message.Payload), message.IdempotencyKey, message.Timestamp,
		); err != nil {
			return fmt.Errorf("insert outbox event %s: %w", message.ID, err)
		}
	}
	return nil
}

// FetchPending returns unpublished events in insertion order. A transaction is
// intentionally not held while publishing to avoid long database locks.
func (store *PgxOutboxStore) FetchPending(ctx context.Context, limit int) ([]Message, error) {
	if store == nil || store.pool == nil {
		return nil, errors.New("outbox store requires a PostgreSQL pool")
	}
	if limit <= 0 {
		return nil, nil
	}
	rows, err := store.pool.Query(ctx, `
SELECT `+outboxEventNames+`
FROM axis_outbox_events
WHERE published_at IS NULL
ORDER BY pipeline_name, sink_name, created_at, id
LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("fetch pending outbox events: %w", err)
	}
	defer rows.Close()
	return scanOutboxMessages(rows)
}

// MarkPublished marks events after successful durable publication.
func (store *PgxOutboxStore) MarkPublished(ctx context.Context, ids []string) error {
	if store == nil || store.pool == nil {
		return errors.New("outbox store requires a PostgreSQL pool")
	}
	if len(ids) == 0 {
		return nil
	}
	if _, err := store.pool.Exec(ctx, `
UPDATE axis_outbox_events
SET published_at = now()
WHERE id = ANY($1) AND published_at IS NULL`, ids); err != nil {
		return fmt.Errorf("mark outbox events published: %w", err)
	}
	return nil
}

func scanOutboxMessages(rows pgx.Rows) ([]Message, error) {
	messages := []Message{}
	for rows.Next() {
		var message Message
		if err := rows.Scan(
			&message.ID,
			&message.Pipeline,
			&message.Sink,
			&message.Topic,
			&message.Payload,
			&message.IdempotencyKey,
			&message.Timestamp,
		); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox events: %w", err)
	}
	return messages, nil
}

// Relay polls the outbox and publishes each event in per-pipeline/sink order.
type Relay struct {
	Store     OutboxStore
	System    System
	Interval  time.Duration
	BatchSize int
	Publisher Publisher
	Metrics   *Metrics
}

var relayLogger = logf.Log.WithName("outbox-relay")

// Start relays until the context is cancelled. Start blocks, so callers should
// run it in a manager runtime.
func (relay *Relay) Start(ctx context.Context) error {
	if relay == nil || relay.Store == nil || relay.System == nil {
		return errors.New("outbox relay requires a store and event system")
	}
	interval := relay.Interval
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	batchSize := relay.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if err := relay.relayOnce(ctx); err != nil {
		relay.recordFailure(err)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := relay.relayOnce(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				relay.recordFailure(err)
			}
		}
	}
}

func (relay *Relay) recordFailure(err error) {
	relayLogger.Error(err, "outbox relay cycle failed; will retry")
	if relay.Metrics != nil {
		relay.Metrics.RelayFailures.Inc()
	}
}

func (relay *Relay) relayOnce(ctx context.Context) error {
	batchSize := relay.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	events, err := relay.Store.FetchPending(ctx, batchSize)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}
	published := make([]string, 0, len(events))
	for _, message := range events {
		var publisher Publisher
		if relay.Publisher != nil {
			publisher = relay.Publisher
		} else {
			var err error
			publisher, err = relay.System.PublisherFor(message.Topic)
			if err != nil {
				return fmt.Errorf("create outbox publisher for topic %s: %w", message.Topic, err)
			}
		}
		if err := publisher.Publish(ctx, message); err != nil {
			return fmt.Errorf("publish outbox event %s: %w", message.ID, err)
		}
		published = append(published, message.ID)
	}
	if err := relay.Store.MarkPublished(ctx, published); err != nil {
		return fmt.Errorf("mark relayed outbox events: %w", err)
	}
	return nil
}

// RelayOnce performs one polling cycle. It is exported for runtime tests.
func (relay *Relay) RelayOnce(ctx context.Context) error {
	return relay.relayOnce(ctx)
}
