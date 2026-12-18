package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DeliveryMode is the sink delivery contract.
//
// +kubebuilder:validation:Enum=AtLeastOnce;AtMostOnce
type DeliveryMode string

const (
	// DeliveryModeAtLeastOnce retries failures and requires an idempotent
	// consumer or idempotency key.
	DeliveryModeAtLeastOnce DeliveryMode = "AtLeastOnce"
	// DeliveryModeAtMostOnce avoids retry-induced duplication but may drop
	// data after failures.
	DeliveryModeAtMostOnce DeliveryMode = "AtMostOnce"
)

// SinkType defines the supported sink target families.
//
// +kubebuilder:validation:Enum=PostgreSQL;MySQL;HTTP;NATS
type SinkType string

const (
	// SinkTypePostgreSQL writes to a CNPG-managed PostgreSQL database.
	SinkTypePostgreSQL SinkType = "PostgreSQL"
	// SinkTypeMySQL writes to an external MySQL-compatible database.
	SinkTypeMySQL SinkType = "MySQL"
	// SinkTypeHTTP delivers structured records to HTTP or webhook endpoints.
	SinkTypeHTTP SinkType = "HTTP"
	// SinkTypeNATS publishes structured records to NATS.
	SinkTypeNATS SinkType = "NATS"
)

// ObjectReference is a namespace-qualified typed reference.
type ObjectReference struct {
	// APIGroup is the referenced resource group. Use "core" for Kubernetes
	// core resources.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	APIGroup string `json:"apiGroup"`

	// Kind is the referenced resource kind.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Kind string `json:"kind"`

	// Name is the referenced object name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Namespace defaults to the Sink namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Namespace *string `json:"namespace,omitempty"`
}

// RetryPolicy bounds retry attempts and backoff.
type RetryPolicy struct {
	// MaxAttempts includes the first attempt.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxAttempts *int32 `json:"maxAttempts,omitempty"`

	// InitialBackoff is the delay before the first retry.
	// +optional
	InitialBackoff *metav1.Duration `json:"initialBackoff,omitempty"`

	// MaxBackoff caps exponential retry delay.
	// +optional
	MaxBackoff *metav1.Duration `json:"maxBackoff,omitempty"`
}

// DeliverySpec defines timeout, retry and dead-letter behavior.
type DeliverySpec struct {
	// Mode is the sink delivery contract.
	// +kubebuilder:default=AtLeastOnce
	Mode DeliveryMode `json:"mode,omitempty"`

	// Timeout bounds one delivery attempt.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Retry configures retries. AtMostOnce must not retry user-data writes.
	// +optional
	Retry *RetryPolicy `json:"retry,omitempty"`

	// DeadLetterTopic receives records that exhausted delivery attempts.
	// This is unrelated to the protocol dead-letter stream.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	DeadLetterTopic *string `json:"deadLetterTopic,omitempty"`
}

// PostgreSQLSinkSpec identifies a CNPG Database resource.
type PostgreSQLSinkSpec struct {
	// SecretRef references a Secret containing PostgreSQL credentials for the
	// target database. When omitted, the CNPG Database owner Secret must be
	// discoverable by the Sink.
	// +optional
	SecretRef *ObjectReference `json:"secretRef,omitempty"`

	// Database references a CNPG Database object.
	Database ObjectReference `json:"database"`

	// Schema is the target PostgreSQL schema.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z_][a-z0-9_]*$`
	// +optional
	Schema *string `json:"schema,omitempty"`

	// Table is the target table. Statement and Table are mutually exclusive;
	// controller validation enforces that rule.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z_][a-z0-9_]*$`
	// +optional
	Table *string `json:"table,omitempty"`

	// Statement is a parameterized SQL statement. Statement and Table are
	// mutually exclusive; controller validation enforces that rule.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16384
	// +optional
	Statement *string `json:"statement,omitempty"`
}

// MySQLSinkSpec configures writes to an external MySQL-compatible database.
type MySQLSinkSpec struct {
	// SecretRef names a Secret in the Sink namespace containing DSN or
	// connection credentials.
	SecretRef ObjectReference `json:"secretRef"`

	// Table is the target table. Statement and Table are mutually exclusive;
	// controller validation enforces that rule.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]*$`
	// +optional
	Table *string `json:"table,omitempty"`

	// Statement is a parameterized MySQL statement. Statement and Table are
	// mutually exclusive; controller validation enforces that rule.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16384
	// +optional
	Statement *string `json:"statement,omitempty"`
}

// HTTPSinkSpec configures structured delivery to an HTTP or webhook endpoint.
type HTTPSinkSpec struct {
	// URL is the destination endpoint.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^https?://`
	URL string `json:"url"`

	// SecretRef optionally references a Secret containing bearer or mTLS
	// credentials.
	// +optional
	SecretRef *ObjectReference `json:"secretRef,omitempty"`
}

// NATSSinkSpec configures structured delivery to NATS.
type NATSSinkSpec struct {
	// URL is the NATS server URL.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^(nats|tls)://`
	URL string `json:"url"`

	// Topic is the destination NATS subject.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	Topic string `json:"topic"`

	// SecretRef optionally references a Secret containing NATS credentials.
	// +optional
	SecretRef *ObjectReference `json:"secretRef,omitempty"`
}

// SinkSpec is exactly one typed sink target. Exactly one target spec must
// match Type, and no mismatched target specs may be set.
//
// +kubebuilder:validation:XValidation:rule="[has(self.postgreSQL),has(self.mysql),has(self.http),has(self.nats)].filter(x, x == true).size() == 1",message="exactly one sink target spec must be set"
// +kubebuilder:validation:XValidation:rule="(self.type == 'PostgreSQL' && has(self.postgreSQL) && !has(self.mysql) && !has(self.http) && !has(self.nats)) || (self.type == 'MySQL' && !has(self.postgreSQL) && has(self.mysql) && !has(self.http) && !has(self.nats)) || (self.type == 'HTTP' && !has(self.postgreSQL) && !has(self.mysql) && has(self.http) && !has(self.nats)) || (self.type == 'NATS' && !has(self.postgreSQL) && !has(self.mysql) && !has(self.http) && has(self.nats))",message="type must match the single configured sink target spec"
// +kubebuilder:validation:XValidation:rule="!has(self.postgreSQL) || !(has(self.postgreSQL.table) && has(self.postgreSQL.statement))",message="postgreSQL.table and postgreSQL.statement are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.mysql) || !(has(self.mysql.table) && has(self.mysql.statement))",message="mysql.table and mysql.statement are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="self.type != 'PostgreSQL' || (has(self.publishesTopic) && has(self.delivery) && has(self.delivery.deadLetterTopic))",message="PostgreSQL requires publishesTopic and delivery.deadLetterTopic"
// +kubebuilder:validation:XValidation:rule="!has(self.sourceTopic) || !has(self.publishesTopic) || self.sourceTopic != self.publishesTopic",message="sourceTopic and publishesTopic must differ"
type SinkSpec struct {
	// Type selects the target-specific spec.
	Type SinkType `json:"type"`

	// SourceTopic is the topic the Sink consumes.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	SourceTopic *string `json:"sourceTopic,omitempty"`

	// PublishesTopic emits a durable event after a successful write. Required
	// for PostgreSQL because persisted events drive downstream sinks.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	PublishesTopic *string `json:"publishesTopic,omitempty"`

	// PostgreSQL configures Type=PostgreSQL.
	// +optional
	PostgreSQL *PostgreSQLSinkSpec `json:"postgreSQL,omitempty"`

	// MySQL configures Type=MySQL.
	// +optional
	MySQL *MySQLSinkSpec `json:"mysql,omitempty"`

	// HTTP configures Type=HTTP.
	// +optional
	HTTP *HTTPSinkSpec `json:"http,omitempty"`

	// NATS configures Type=NATS.
	// +optional
	NATS *NATSSinkSpec `json:"nats,omitempty"`

	// Delivery configures retries, timeout and dead-letter behavior.
	// +optional
	Delivery *DeliverySpec `json:"delivery,omitempty"`
}

// SinkStatus reports whether the Sink's target resolves and its workload runs.
type SinkStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail target resolution and runtime health.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Sink is the Axis schema for one topic consumer that writes to a database or
// another target. A Sink object is one sink; it has no list of sinks.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=sinks,singular=sink,scope=Namespaced,categories=axis
// +kubebuilder:printcolumn:name="Type",type="string",JSONPath=".spec.type"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Sink struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SinkSpec   `json:"spec"`
	Status SinkStatus `json:"status,omitempty"`
}

// SinkList contains Sink objects.
//
// +kubebuilder:object:root=true
type SinkList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Sink `json:"items"`
}
