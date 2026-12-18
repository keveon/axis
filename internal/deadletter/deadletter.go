// Package deadletter holds the dead-letter record format and the bounded
// queue every writer (Dispatcher, Protocol core process) uses. Writing to
// JetStream is a Sink implementation; the queue keeps storage latency off the
// connection path.
package deadletter

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/go-logr/logr"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

// Reasons a record can carry. The set is closed: Sinks and dashboards
// key on these values.
const (
	ReasonNoMatch               = "NoMatch"
	ReasonMatchTimeout          = "MatchTimeout"
	ReasonParserUnreachable     = "ParserUnreachable"
	ReasonParserClosedMidStream = "ParserClosedMidStream"
	ReasonNoParser              = "NoParser"
)

// SchemaVersion is the record format version.
const SchemaVersion = "1"

// DefaultMaxBytes is the most raw payload one record stores.
const DefaultMaxBytes = 8192

// DefaultQueueCapacity is the default number of records held in memory.
const DefaultQueueCapacity = 1024

// Record is one dead-letter entry. The payload is the raw bytes as the
// device sent them, Base64 encoded.
type Record struct {
	SchemaVersion string `json:"schemaVersion"`
	ID            string `json:"id"`
	Reason        string `json:"reason"`
	Transport     string `json:"transport"`
	Receiver      string `json:"receiver"`
	Namespace     string `json:"namespace"`
	RemoteAddr    string `json:"remoteAddr"`
	ReceivedAt    string `json:"receivedAt"`
	Protocol      string `json:"protocol"`
	Parser        string `json:"parser"`
	BytesTotal    int    `json:"bytesTotal"`
	BytesStored   int    `json:"bytesStored"`
	Truncated     bool   `json:"truncated"`
	Payload       string `json:"payload"`
	Message       string `json:"message"`
}

// NewRecord builds a record, truncating payload to maxBytes.
func NewRecord(reason string, payload []byte, maxBytes int) Record {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	stored := payload
	truncated := false
	if len(payload) > maxBytes {
		stored = payload[:maxBytes]
		truncated = true
	}
	return Record{
		SchemaVersion: SchemaVersion,
		ID:            uuid.NewString(),
		Reason:        reason,
		BytesTotal:    len(payload),
		BytesStored:   len(stored),
		Truncated:     truncated,
		Payload:       base64.StdEncoding.EncodeToString(stored),
	}
}

// Sink stores records. Publish must not block on slow storage beyond its
// own bounded resources; the queue in front of it already shed load.
type Sink interface {
	Publish(ctx context.Context, record Record) error
}

// ErrQueueFull is returned by Queue.Offer when the bounded queue is full.
var ErrQueueFull = errors.New("dead letter queue is full")

// Queue is the bounded in-memory queue in front of a Sink. Offers never
// block; when the queue is full the record is dropped and counted.
type Queue struct {
	records chan Record
	sink    Sink
	// Dropped counts records lost to a full queue or a failing sink.
	Dropped atomic.Int64
	// Written counts records the sink accepted.
	Written atomic.Int64

	cancel context.CancelFunc
	wg     sync.WaitGroup

	// onError, if set, receives errors that caused a record to be dropped.
	onError func(record Record, err error)
}

// NewQueue returns a queue of the given capacity draining to sink.
func NewQueue(capacity int, sink Sink) *Queue {
	if capacity <= 0 {
		capacity = DefaultQueueCapacity
	}
	return &Queue{
		records: make(chan Record, capacity),
		sink:    sink,
	}
}

// WithErrorHandler sets a callback invoked for every dropped record.
func (queue *Queue) WithErrorHandler(handler func(record Record, err error)) *Queue {
	queue.onError = handler
	return queue
}

// Start begins the single writer goroutine that drains the queue.
func (queue *Queue) Start(ctx context.Context) {
	ctx, queue.cancel = context.WithCancel(ctx)
	queue.wg.Add(1)
	go func() {
		defer queue.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case record := <-queue.records:
				if err := queue.sink.Publish(ctx, record); err != nil {
					queue.Dropped.Add(1)
					queue.report(record, err)
				} else {
					queue.Written.Add(1)
				}
			}
		}
	}()
}

// Stop waits for the writer goroutine to finish the record it is on.
func (queue *Queue) Stop() {
	if queue.cancel != nil {
		queue.cancel()
	}
	queue.wg.Wait()
}

// Offer enqueues a record without blocking. It returns ErrQueueFull when the
// record was dropped.
func (queue *Queue) Offer(record Record) error {
	select {
	case queue.records <- record:
		return nil
	default:
		queue.Dropped.Add(1)
		queue.report(record, ErrQueueFull)
		return ErrQueueFull
	}
}

func (queue *Queue) report(record Record, err error) {
	if queue.onError != nil {
		queue.onError(record, err)
	}
}

// DiscardSink drops every record. It keeps the core process runnable before
// the JetStream sink (step 6) exists and in tests that only inspect the
// queue.
type DiscardSink struct{}

// Publish implements Sink.
func (DiscardSink) Publish(context.Context, Record) error {
	return nil
}

// LogSink logs records without their payload. Payloads may contain device
// addresses and must never reach logs. It is the fallback sink until the
// JetStream sink (step 6) is wired in.
type LogSink struct {
	Logger logr.Logger
}

// Publish implements Sink.
func (sink LogSink) Publish(_ context.Context, record Record) error {
	sink.Logger.Info("dead letter",
		"id", record.ID,
		"reason", record.Reason,
		"namespace", record.Namespace,
		"protocol", record.Protocol,
		"parser", record.Parser,
		"bytesStored", record.BytesStored,
		"truncated", record.Truncated,
		"remoteAddr", record.RemoteAddr,
		"message", record.Message,
	)
	return nil
}

// Subject builds the concrete subject a record is published to:
// axis-deadletter.<namespace>.<origin>.<reason>, where origin is the
// Receiver name, or the Protocol name when there is no Receiver header.
func Subject(prefix string, record Record) string {
	if prefix == "" {
		prefix = "axis-deadletter"
	}
	origin := record.Receiver
	if origin == "" {
		origin = record.Protocol
	}
	return fmt.Sprintf("%s.%s.%s.%s", prefix, record.Namespace, origin, record.Reason)
}
