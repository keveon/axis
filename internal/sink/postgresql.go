package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/keveon/axis/internal/event"
)

var statementPlaceholder = regexp.MustCompile(`\$(\d+)`)

// PostgreSQLSinkConfig carries validated constructor inputs.
type PostgreSQLSinkConfig struct {
	Pool           *pgxpool.Pool
	Outbox         event.OutboxStore
	Schema         string
	Table          string
	Statement      string
	PublishesTopic string
}

// PostgreSQLSink is a sink using the current connection pool.
type PostgreSQLSink struct {
	Pool           *pgxpool.Pool
	Outbox         event.OutboxStore
	Schema         string
	Table          string
	Statement      string
	PublishesTopic string
}

// NewDurableSink is a compile-time assertion that PostgreSQLSink implements
// the event handler contract.
var _ event.Handler = (*PostgreSQLSink)(nil)

// NewPostgreSQLSink validates the configuration and returns a sink.
func NewPostgreSQLSink(spec PostgreSQLSinkConfig) (*PostgreSQLSink, error) {
	if spec.Outbox == nil {
		return nil, errors.New("PostgreSQL sink requires an outbox store")
	}
	if spec.PublishesTopic == "" {
		return nil, errors.New("PostgreSQL sink requires a publishes topic")
	}
	sink := &PostgreSQLSink{
		Pool:           spec.Pool,
		Outbox:         spec.Outbox,
		Schema:         spec.Schema,
		Table:          spec.Table,
		Statement:      spec.Statement,
		PublishesTopic: spec.PublishesTopic,
	}
	if err := sink.validate(); err != nil {
		return nil, err
	}
	if spec.Pool == nil {
		return nil, errors.New("PostgreSQL sink requires a connection pool")
	}
	return sink, nil
}

// ValidatePostgreSQLSinkConfig validates target configuration before pool setup.
func ValidatePostgreSQLSinkConfig(spec PostgreSQLSinkConfig) error {
	sink := &PostgreSQLSink{
		Schema:         spec.Schema,
		Table:          spec.Table,
		Statement:      spec.Statement,
		PublishesTopic: spec.PublishesTopic,
	}
	return sink.validate()
}

// validate ensures exactly one target expression exists and all SQL
// identifiers are safe.
func (sink *PostgreSQLSink) validate() error {
	switch {
	case sink.Table != "" && sink.Statement != "":
		return errors.New("table and statement are mutually exclusive")
	case sink.Table != "":
		if err := validatePostgreSQLIdentifier(sink.Table); err != nil {
			return fmt.Errorf("validate table: %w", err)
		}
		if sink.Schema != "" {
			if err := validatePostgreSQLIdentifier(sink.Schema); err != nil {
				return fmt.Errorf("validate schema: %w", err)
			}
		}
	case sink.Statement != "":
		maxPlaceholder := 0
		for _, match := range statementPlaceholder.FindAllStringSubmatchIndex(sink.Statement, -1) {
			placeholder := parseDecimal(sink.Statement[match[2]:match[3]])
			if placeholder <= 0 {
				return errors.New("statement placeholders must be positive")
			}
			maxPlaceholder = max(maxPlaceholder, placeholder)
		}
		if maxPlaceholder == 0 {
			return errors.New("statement must contain at least one parameter placeholder")
		}
	default:
		return errors.New("table or statement must be configured")
	}
	return nil
}

// Handle writes the structured payload in one transaction and appends an
// outbox event with the original message ID.
func (sink *PostgreSQLSink) Handle(ctx context.Context, message event.Message) error {
	var payload map[string]any
	if err := json.Unmarshal(message.Payload, &payload); err != nil {
		return fmt.Errorf("decode PostgreSQL sink payload: %w", err)
	}
	tx, err := sink.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin PostgreSQL transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := sink.write(ctx, tx, payload); err != nil {
		return err
	}
	outboxMessage := message
	outboxMessage.Topic = sink.PublishesTopic
	outboxMessage.Sink = "postgreSQL"
	outboxMessage.IdempotencyKey = message.ID
	if err := sink.Outbox.Insert(ctx, tx, []event.Message{outboxMessage}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit PostgreSQL transaction: %w", err)
	}
	return nil
}

func (sink *PostgreSQLSink) write(ctx context.Context, tx pgx.Tx, payload map[string]any) error {
	if sink.Table != "" {
		columns := sortedKeys(payload)
		if err := validatePostgreSQLColumns(columns); err != nil {
			return err
		}
		placeholders := make([]string, len(columns))
		for index := range columns {
			placeholders[index] = fmt.Sprintf("$%d", index+1)
		}
		var table strings.Builder
		if sink.Schema != "" {
			table.WriteString(sink.Schema)
			table.WriteString(".")
		}
		table.WriteString(sink.Table)
		query := fmt.Sprintf(
			"INSERT INTO %s (%s) VALUES (%s)",
			table.String(), strings.Join(columns, ", "), strings.Join(placeholders, ", "),
		)
		values := make([]any, len(columns))
		for index, column := range columns {
			values[index] = payload[column]
		}
		if _, err := tx.Exec(ctx, query, values...); err != nil {
			return fmt.Errorf("write PostgreSQL table %s: %w", table.String(), err)
		}
		return nil
	}
	maxPlaceholder := 0
	for _, match := range statementPlaceholder.FindAllStringSubmatchIndex(sink.Statement, -1) {
		placeholder := parseDecimal(sink.Statement[match[2]:match[3]])
		maxPlaceholder = max(maxPlaceholder, placeholder)
	}
	values := make([]any, maxPlaceholder)
	for number, value := range mapPlaceholderValues(payload) {
		values[number-1] = value
	}
	if _, err := tx.Exec(ctx, sink.Statement, values...); err != nil {
		return fmt.Errorf("execute PostgreSQL statement: %w", err)
	}
	return nil
}

func mapPlaceholderValues(payload map[string]any) map[int]any {
	values := make(map[int]any)
	for index, column := range sortedKeys(payload) {
		values[index+1] = payload[column]
	}
	return values
}

func parseDecimal(value string) int {
	number, err := strconv.Atoi(value)
	if err != nil {
		return -1
	}
	return number
}

func sortedKeys(payload map[string]any) []string {
	keys := make([]string, 0, len(payload))
	for key := range payload {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func validatePostgreSQLIdentifier(value string) error {
	if value == "" {
		return errors.New("identifier must not be empty")
	}
	for index, character := range value {
		validStart := character == '_' || (character >= 'a' && character <= 'z')
		validRest := validStart || (character >= '0' && character <= '9')
		if index == 0 && !validStart {
			return errors.New("identifier must start with a lowercase letter or underscore")
		}
		if index > 0 && !validRest {
			return errors.New("identifier may contain only lowercase letters, digits and underscores")
		}
	}
	return nil
}

func validatePostgreSQLColumns(columns []string) error {
	for _, column := range columns {
		if err := validatePostgreSQLIdentifier(column); err != nil {
			return fmt.Errorf("validate PostgreSQL column: %w", err)
		}
	}
	return nil
}
