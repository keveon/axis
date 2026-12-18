package deadletter

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type captureSink struct {
	records chan Record
	fail    bool
}

func (sink *captureSink) Publish(_ context.Context, record Record) error {
	if sink.fail {
		return errors.New("nats down")
	}
	sink.records <- record
	return nil
}

func TestNewRecordTruncates(t *testing.T) {
	payload := []byte(strings.Repeat("x", 100))
	record := NewRecord(ReasonNoParser, payload, 40)
	if record.BytesTotal != 100 || record.BytesStored != 40 || !record.Truncated {
		t.Fatalf("record = %+v", record)
	}
	if record.Payload == "" || len(record.Payload) < 40 {
		t.Fatalf("payload = %q", record.Payload)
	}
	full := NewRecord(ReasonNoMatch, []byte("abc"), 0)
	if full.BytesStored != 3 || full.Truncated || full.SchemaVersion != SchemaVersion {
		t.Fatalf("full = %+v", full)
	}
}

func TestQueueDrainsToSinkAndCounts(t *testing.T) {
	sink := &captureSink{records: make(chan Record, 4)}
	queue := NewQueue(4, sink)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)
	for index := 0; index < 3; index++ {
		if err := queue.Offer(Record{Reason: ReasonNoMatch}); err != nil {
			t.Fatalf("Offer: %v", err)
		}
	}
	deadline := time.After(time.Second)
	for index := 0; index < 3; index++ {
		select {
		case <-sink.records:
		case <-deadline:
			t.Fatal("sink did not receive the records")
		}
	}
	queue.Stop()
	if queue.Written.Load() != 3 || queue.Dropped.Load() != 0 {
		t.Fatalf("written = %d dropped = %d", queue.Written.Load(), queue.Dropped.Load())
	}
}

func TestQueueDropsWhenFull(t *testing.T) {
	sink := &captureSink{records: make(chan Record)}
	// Not started: nothing drains, so the queue fills up.
	queue := NewQueue(2, sink)
	_ = queue.Offer(Record{})
	_ = queue.Offer(Record{})
	if err := queue.Offer(Record{}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Offer on a full queue = %v, want ErrQueueFull", err)
	}
	if queue.Dropped.Load() != 1 {
		t.Fatalf("Dropped = %d, want 1", queue.Dropped.Load())
	}
}

func TestQueueCountsSinkFailures(t *testing.T) {
	sink := &captureSink{records: make(chan Record), fail: true}
	queue := NewQueue(4, sink)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue.Start(ctx)
	_ = queue.Offer(Record{})
	deadline := time.Now().Add(time.Second)
	for queue.Dropped.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if queue.Dropped.Load() != 1 {
		t.Fatalf("Dropped = %d, want 1", queue.Dropped.Load())
	}
	queue.Stop()
}

func TestSubject(t *testing.T) {
	record := Record{Namespace: "default", Receiver: "sensors", Reason: ReasonNoMatch}
	if got := Subject("", record); got != "axis-deadletter.default.sensors.NoMatch" {
		t.Fatalf("Subject = %s", got)
	}
	record = Record{Namespace: "sensors", Protocol: "sl651", Reason: ReasonNoParser}
	if got := Subject("axis-deadletter", record); got != "axis-deadletter.sensors.sl651.NoParser" {
		t.Fatalf("Subject = %s", got)
	}
	if got := Subject("custom", Record{Namespace: "ns", Receiver: "r", Reason: ReasonNoParser}); got != "custom.ns.r.NoParser" {
		t.Fatalf("Subject = %s", got)
	}
}

// logCapture records every key-value a logger emits.
type logCapture struct {
	keys []any
}

func (capture *logCapture) Init(logr.RuntimeInfo) {}
func (capture *logCapture) Enabled(int) bool      { return true }
func (capture *logCapture) Info(_ int, _ string, keysAndValues ...any) {
	capture.keys = append(capture.keys, keysAndValues...)
}
func (*logCapture) Error(error, string, ...any) {}
func (*logCapture) WithValues(keysAndValues ...any) logr.LogSink {
	return &logCapture{keys: keysAndValues}
}
func (*logCapture) WithName(string) logr.LogSink { return &logCapture{} }

func TestLogSinkNeverLogsPayload(t *testing.T) {
	capture := &logCapture{}
	sink := LogSink{Logger: logr.New(capture)}
	if err := sink.Publish(context.Background(), Record{Payload: "c2VjcmV0", Reason: ReasonNoMatch}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	rendered := ""
	for _, key := range capture.keys {
		rendered += strings.TrimSpace(strings.ToLower(stringify(key))) + " "
	}
	if strings.Contains(rendered, "c2vjcmv0") || strings.Contains(rendered, "payload") {
		t.Fatalf("log output mentions the payload: %s", rendered)
	}
	if !strings.Contains(rendered, "nomatch") {
		t.Fatalf("log output lacks the reason: %s", rendered)
	}
}

func stringify(value any) string {
	text, _ := value.(string)
	return text
}

func TestDiscardSink(t *testing.T) {
	if err := (DiscardSink{}).Publish(context.Background(), Record{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}
