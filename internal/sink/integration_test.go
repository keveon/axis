package sink_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	testcontainers "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/keveon/axis/internal/event"
	"github.com/keveon/axis/internal/sink"
)

func testPostgreSQLImage() string {
	if image := os.Getenv("AXIS_TEST_POSTGRESQL_IMAGE"); image != "" {
		return image
	}
	return "postgres:17-alpine"
}

func startPostgreSQL(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	container, err := testcontainers.Run(
		ctx,
		testPostgreSQLImage(),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_PASSWORD": "axis-test",
			"POSTGRES_USER":     "axis-test",
			"POSTGRES_DB":       "axis-test",
		}),
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(30*time.Second),
			wait.ForListeningPort("5432/tcp"),
		),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL container: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Fatalf("terminate PostgreSQL container: %v", err)
		}
	})
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("get PostgreSQL port: %v", err)
	}
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("get PostgreSQL host: %v", err)
	}
	pool, err := pgxpool.New(ctx, "postgres://axis-test:axis-test@"+host+":"+port.Port()+"/axis-test?sslmode=disable")
	if err != nil {
		t.Fatalf("connect PostgreSQL: %v", err)
	}
	t.Cleanup(pool.Close)
	var ready bool
	for attempt := 0; attempt < 20; attempt++ {
		if _, err := pool.Exec(ctx, "SELECT 1"); err == nil {
			ready = true
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for PostgreSQL: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !ready {
		t.Fatal("PostgreSQL did not become ready")
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE measurements (device_id TEXT, value DOUBLE PRECISION)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return pool
}

func TestPostgreSQLSinkCommitsDataAndOutboxTogether(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := startPostgreSQL(t, ctx)
	outbox := event.NewPgxOutboxStore(pool)
	if err := outbox.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	pgSink, err := sink.NewPostgreSQLSink(sink.PostgreSQLSinkConfig{
		Pool:           pool,
		Outbox:         outbox,
		Table:          "measurements",
		PublishesTopic: "sensor.persisted",
	})
	if err != nil {
		t.Fatalf("create sink: %v", err)
	}
	message := event.Message{
		ID:        "message-1",
		Pipeline:  "sensor-ingest",
		Sink:      "local-history",
		Topic:     "sensor.events",
		Payload:   []byte(`{"device_id":"a","value":1}`),
		Timestamp: time.Now().UTC(),
	}
	if err := pgSink.Handle(ctx, message); err != nil {
		t.Fatalf("handle message: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM measurements`).Scan(&count); err != nil {
		t.Fatalf("query measurements: %v", err)
	}
	if count != 1 {
		t.Fatalf("measurement count = %d, want 1", count)
	}
	events, err := outbox.FetchPending(ctx, 10)
	if err != nil {
		t.Fatalf("fetch outbox: %v", err)
	}
	if len(events) != 1 || events[0].ID != message.ID || events[0].Topic != "sensor.persisted" {
		t.Fatalf("outbox events = %#v, want original message republished", events)
	}
	if events[0].IdempotencyKey != message.ID {
		t.Fatalf("idempotency key = %q, want %q", events[0].IdempotencyKey, message.ID)
	}
}

func TestPostgreSQLSinkRollsBackWhenOutboxFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := startPostgreSQL(t, ctx)
	outbox := event.NewPgxOutboxStore(pool)
	if err := outbox.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	pgSink, err := sink.NewPostgreSQLSink(sink.PostgreSQLSinkConfig{
		Pool:           pool,
		Outbox:         outbox,
		Table:          "measurements",
		PublishesTopic: "sensor.persisted",
	})
	if err != nil {
		t.Fatalf("create sink: %v", err)
	}
	err = pgSink.Handle(ctx, event.Message{
		ID:       "message-2",
		Pipeline: "sensor-ingest",
		Topic:    "sensor.events",
		Payload:  []byte(`{invalid-json`),
	})
	if err == nil || !strings.Contains(err.Error(), "decode PostgreSQL sink payload") {
		t.Fatalf("handle error = %v, want payload decode failure", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM measurements`).Scan(&count); err != nil {
		t.Fatalf("query measurements: %v", err)
	}
	if count != 0 {
		t.Fatalf("measurement count = %d, want 0 after rollback", count)
	}
	events, err := outbox.FetchPending(ctx, 10)
	if err != nil {
		t.Fatalf("fetch outbox: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("outbox events = %#v, want none after rollback", events)
	}
}

func TestPostgreSQLSinkRejectsUnsafeDynamicColumns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := startPostgreSQL(t, ctx)
	outbox := event.NewPgxOutboxStore(pool)
	if err := outbox.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	pgSink, err := sink.NewPostgreSQLSink(sink.PostgreSQLSinkConfig{
		Pool:           pool,
		Outbox:         outbox,
		Table:          "measurements",
		PublishesTopic: "sensor.persisted",
	})
	if err != nil {
		t.Fatalf("create sink: %v", err)
	}
	err = pgSink.Handle(ctx, event.Message{
		ID:       "message-unsafe-column",
		Pipeline: "sensor-ingest",
		Topic:    "sensor.events",
		Payload:  []byte(`{"device_id":"a","value from users":1}`),
	})
	if err == nil || !strings.Contains(err.Error(), "validate PostgreSQL column") {
		t.Fatalf("handle error = %v, want unsafe dynamic column failure", err)
	}
}
