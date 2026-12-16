package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RouteKind defines the Gateway API route kinds accepted by Pipeline ingress.
//
// +kubebuilder:validation:Enum=TCPRoute;UDPRoute;HTTPRoute;TLSRoute
type RouteKind string

const (
	// RouteKindTCP is a Gateway API TCPRoute.
	RouteKindTCP RouteKind = "TCPRoute"
	// RouteKindUDP is a Gateway API UDPRoute.
	RouteKindUDP RouteKind = "UDPRoute"
	// RouteKindHTTP is a Gateway API HTTPRoute.
	RouteKindHTTP RouteKind = "HTTPRoute"
	// RouteKindTLS is a Gateway API TLSRoute.
	RouteKindTLS RouteKind = "TLSRoute"
)

// GatewayGroup is the canonical Gateway API group.
const GatewayGroup = "gateway.networking.k8s.io"

// CoreGroup is the Kubernetes core API group.
const CoreGroup = "core"

// TapMode defines what is copied by a tap.
//
// +kubebuilder:validation:Enum=Raw
type TapMode string

const (
	// TapModeRaw copies the unchanged ingress byte stream.
	TapModeRaw TapMode = "Raw"
)

// FailurePolicy defines sink and tap behavior after a delivery failure.
//
// +kubebuilder:validation:Enum=Ignore;Buffer;Fail
type FailurePolicy string

const (
	// FailurePolicyIgnore drops the auxiliary delivery after retries are
	// exhausted and never blocks the primary pipeline.
	FailurePolicyIgnore FailurePolicy = "Ignore"
	// FailurePolicyBuffer retains auxiliary data for later retry while bounded
	// resources allow.
	FailurePolicyBuffer FailurePolicy = "Buffer"
	// FailurePolicyFail marks the primary processing failed. It must not be
	// used for best-effort taps.
	FailurePolicyFail FailurePolicy = "Fail"
)

// DeliveryMode defines the sink delivery contract.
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
	// core resources and "gateway.networking.k8s.io" for Gateway API resources.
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

	// Namespace defaults to the Pipeline namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Namespace *string `json:"namespace,omitempty"`
}

// GatewayIngressSpec identifies an existing Gateway API route.
type GatewayIngressSpec struct {
	// Gateway is the parent Gateway used for status and ownership checks.
	Gateway ObjectReference `json:"gateway"`

	// Route is the Gateway API route whose backend points to Axis Ingress.
	Route ObjectReference `json:"route"`

	// ListenerName optionally scopes status and configuration to one Gateway
	// listener.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ListenerName *string `json:"listenerName,omitempty"`
}

// TapBackendReference is a raw tap destination.
type TapBackendReference struct {
	// APIGroup defaults to core for a Service backend.
	// +kubebuilder:default=core
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	APIGroup string `json:"apiGroup,omitempty"`

	// Kind is the backend kind.
	// +kubebuilder:default=Service
	// +kubebuilder:validation:Enum=Service
	Kind string `json:"kind,omitempty"`

	// Name is the backend object name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Namespace defaults to the Pipeline namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Namespace *string `json:"namespace,omitempty"`

	// Port is the backend Service port.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// TapSpec copies raw ingress traffic to an auxiliary backend. It does not
// replace a parsed sink.
type TapSpec struct {
	// Name is unique within the Pipeline.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Mode selects raw byte-stream mirroring.
	// +kubebuilder:default=Raw
	Mode TapMode `json:"mode,omitempty"`

	// Backend is the auxiliary destination.
	Backend TapBackendReference `json:"backend"`

	// FailurePolicy controls the effect of tap delivery failures. Ignore is
	// the safe default for sensors that cannot resend.
	// +kubebuilder:default=Ignore
	FailurePolicy FailurePolicy `json:"failurePolicy,omitempty"`

	// Timeout bounds one auxiliary delivery attempt.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// BufferSize is the maximum transient buffer retained while applying the
	// Buffer failure policy.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1073741824
	// +optional
	BufferSize *int32 `json:"bufferSize,omitempty"`
}

// ParseSpec connects the pipeline to one Protocol and its parser. Protocol
// lookup is enabled when this field is set. Omit it only for pipelines that do
// not require Axis protocol dispatch.
type ParseSpec struct {
	// ProtocolRef is a Protocol object in the same namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ProtocolRef string `json:"protocolRef"`

	// OutputTopic receives normalized records produced by the Parser.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	OutputTopic *string `json:"outputTopic,omitempty"`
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
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	DeadLetterTopic *string `json:"deadLetterTopic,omitempty"`
}

// PostgreSQLSinkSpec identifies a CNPG Database resource.
type PostgreSQLSinkSpec struct {
	// SecretRef references a Secret containing PostgreSQL credentials for the
	// target database. When omitted, the CNPG Database owner Secret
	// must be discoverable by the operator.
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
	// SecretRef names a Secret in the Pipeline namespace containing DSN or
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

// SinkSpec is exactly one typed sink target. Exactly one target spec must match
// Type, and no mismatched target specs may be set.
//
// +kubebuilder:validation:XValidation:rule="[has(self.postgreSQL),has(self.mysql),has(self.http),has(self.nats)].filter(x, x == true).size() == 1",message="exactly one sink target spec must be set"
// +kubebuilder:validation:XValidation:rule="(self.type == 'PostgreSQL' && has(self.postgreSQL) && !has(self.mysql) && !has(self.http) && !has(self.nats)) || (self.type == 'MySQL' && !has(self.postgreSQL) && has(self.mysql) && !has(self.http) && !has(self.nats)) || (self.type == 'HTTP' && !has(self.postgreSQL) && !has(self.mysql) && has(self.http) && !has(self.nats)) || (self.type == 'NATS' && !has(self.postgreSQL) && !has(self.mysql) && !has(self.http) && has(self.nats))",message="type must match the single configured sink target spec"
// +kubebuilder:validation:XValidation:rule="!has(self.postgreSQL) || !(has(self.postgreSQL.table) && has(self.postgreSQL.statement))",message="postgreSQL.table and postgreSQL.statement are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!has(self.mysql) || !(has(self.mysql.table) && has(self.mysql.statement))",message="mysql.table and mysql.statement are mutually exclusive"
type SinkSpec struct {
	// Name is unique within the Pipeline.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Type selects the target-specific spec.
	Type SinkType `json:"type"`

	// SourceTopic defaults to the parsed output topic or the pipeline source
	// topic.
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

// PipelineSpec declares one ingress data path, optional raw taps, parsing and
// typed sinks.
type PipelineSpec struct {
	// Ingress identifies an existing Gateway API route.
	Ingress GatewayIngressSpec `json:"ingress"`

	// Taps copy raw ingress bytes to auxiliary backends.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	Taps []TapSpec `json:"taps,omitempty"`

	// Parse associates the ingress with one Protocol and parser. Omit it only
	// when Gateway API already dispatches to the parser without Axis lookup.
	// +optional
	Parse *ParseSpec `json:"parse,omitempty"`

	// SourceTopic receives normalized parser records when Parse is configured.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9._/-]+$`
	// +optional
	SourceTopic *string `json:"sourceTopic,omitempty"`

	// Sinks declare the parsed data destinations.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	Sinks []SinkSpec `json:"sinks"`
}

// SinkStatus reports one sink's observed target and delivery state.
type SinkStatus struct {
	// Name matches SinkSpec.Name.
	Name string `json:"name"`

	// ObservedGeneration is the Pipeline generation observed for this sink.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail target reachability, credential health and delivery
	// state.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// TapStatus reports one raw tap's observed state.
type TapStatus struct {
	// Name matches TapSpec.Name.
	Name string `json:"name"`

	// ObservedGeneration is the Pipeline generation observed for this tap.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail backend reachability, buffering and delivery health.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PipelineStatus reports route, parser, topic, tap and sink readiness.
type PipelineStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions describe configuration, ingress, parser and event topology.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Taps mirror TapSpec order and are omitted when no taps are declared.
	// +optional
	Taps []TapStatus `json:"taps,omitempty"`

	// Sinks mirror SinkSpec order.
	// +optional
	Sinks []SinkStatus `json:"sinks,omitempty"`
}

// Pipeline is the Axis schema for a raw tap, parse, topic and sink topology.
// It does not manage database instances or store credentials.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=pipelines,singular=pipeline,scope=Namespaced,categories=axis
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Sinks",type="string",JSONPath=".status.sinks[*].name"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Pipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PipelineSpec   `json:"spec"`
	Status PipelineStatus `json:"status,omitempty"`
}

// PipelineList contains Pipeline objects.
//
// +kubebuilder:object:root=true
type PipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Pipeline `json:"items"`
}
