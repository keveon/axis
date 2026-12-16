package sink_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/keveon/axis/internal/event"
	"github.com/keveon/axis/internal/sink"
)

func TestNewPostgreSQLSinkValidatesConfiguration(t *testing.T) {
	testCases := []struct {
		name    string
		table   string
		sql     string
		wantErr string
	}{
		{name: "table", table: "measurement"},
		{name: "statement", sql: "INSERT INTO measurements (device_id) VALUES ($1)"},
		{name: "mutually-exclusive", table: "measurements", sql: "INSERT INTO measurements VALUES ($1)", wantErr: "mutually exclusive"},
		{name: "unsafe-table", table: "measurements; DROP TABLE users", wantErr: "identifier"},
		{name: "missing-placeholder", sql: "INSERT INTO measurements (device_id) VALUES ('x')", wantErr: "parameter placeholder"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := sink.ValidatePostgreSQLSinkConfig(sink.PostgreSQLSinkConfig{
				Outbox:         &fakeOutbox{},
				Table:          testCase.table,
				Statement:      testCase.sql,
				PublishesTopic: "sensor.persisted",
			})
			if testCase.wantErr == "" {
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, testCase.wantErr)
			}
		})
	}
}

type fakeOutbox struct{}

func (outbox *fakeOutbox) Insert(context.Context, pgx.Tx, []event.Message) error { return nil }
func (outbox *fakeOutbox) FetchPending(context.Context, int) ([]event.Message, error) {
	return nil, nil
}
func (outbox *fakeOutbox) MarkPublished(context.Context, []string) error { return nil }
