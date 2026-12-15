package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ProtocolMatchKind defines how a rule matches received bytes.
//
// +kubebuilder:validation:Enum=Magic;Prefix;Regex
type ProtocolMatchKind string

const (
	// ProtocolMatchMagic compares a byte sequence at a fixed offset.
	ProtocolMatchMagic ProtocolMatchKind = "Magic"
	// ProtocolMatchPrefix compares a byte sequence at offset zero.
	ProtocolMatchPrefix ProtocolMatchKind = "Prefix"
	// ProtocolMatchRegex applies a regular expression to the sniff buffer.
	ProtocolMatchRegex ProtocolMatchKind = "Regex"
)

// PayloadEncoding defines how Value is interpreted.
//
// +kubebuilder:validation:Enum=Text;Base64
type PayloadEncoding string

const (
	// PayloadEncodingText interprets Value as UTF-8 bytes.
	PayloadEncodingText PayloadEncoding = "Text"
	// PayloadEncodingBase64 decodes Value as standard Base64.
	PayloadEncodingBase64 PayloadEncoding = "Base64"
)

// BinaryRuleQualifier applies an additional binary-frame assertion after the
// primary rule matches. It exists for variant protocols that share a frame
// header with a base protocol and differ in a fixed frame field.
type BinaryRuleQualifier struct {
	// Offset is the zero-based frame offset to test.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=4095
	Offset int32 `json:"offset"`

	// Value contains the expected raw bytes encoded as standard Base64.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	Value string `json:"value"`

	// Length is the number of raw bytes compared from Value.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4096
	Length *int32 `json:"length,omitempty"`
}

// ProtocolRule is one positive match rule for a sniffed payload.
type ProtocolRule struct {
	// Kind is the matching strategy.
	// Regex rules cannot be evaluated on partial payloads; anchor them to a
	// complete frame header so they do not match on the first bytes.
	Kind ProtocolMatchKind `json:"kind"`

	// Value contains text bytes or Base64-encoded bytes, depending on Encoding.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	Value string `json:"value"`

	// Encoding selects how Value is decoded.
	// +kubebuilder:default=Text
	Encoding PayloadEncoding `json:"encoding,omitempty"`

	// Offset is the zero-based byte offset used by Magic matching.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Offset *int32 `json:"offset,omitempty"`

	// CaseInsensitive applies to Text and Regex matching.
	// +kubebuilder:default=false
	// +optional
	CaseInsensitive *bool `json:"caseInsensitive,omitempty"`

	// Priority orders detection; lower values run first. Rules with equal
	// priority retain their declaration order.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000000
	// +optional
	Priority *int32 `json:"priority,omitempty"`

	// RequireBinary optionally requires raw bytes at one or more frame
	// offsets. All qualifiers must match.
	// +optional
	// +listType=atomic
	RequireBinary []BinaryRuleQualifier `json:"requireBinary,omitempty"`
}

// ParserReference identifies a Service that accepts the buffered stream.
type ParserReference struct {
	// Name is the Service name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Namespace is optional for a Service in the same namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Namespace *string `json:"namespace,omitempty"`

	// Port is the Parser Service port.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// Protocol is the transport used by Axis Ingress. TCP is currently the
	// only supported mode.
	// +kubebuilder:default=TCP
	// +kubebuilder:validation:Enum=TCP
	Protocol string `json:"protocol,omitempty"`
}

// ProtocolSpec configures protocol identification and parser dispatch.
type ProtocolSpec struct {
	// Rules contains at least one positive detection rule.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Rules []ProtocolRule `json:"rules"`

	// BufferSize is the maximum number of payload bytes retained for matching.
	// +kubebuilder:default=4096
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1048576
	// +optional
	BufferSize *int32 `json:"bufferSize,omitempty"`

	// MatchTimeout bounds protocol matching. It must be lower than any ingress
	// idle timeout.
	// +optional
	MatchTimeout *metav1.Duration `json:"matchTimeout,omitempty"`

	// Parser points to the Service that receives matched payload bytes.
	Parser ParserReference `json:"parser"`
}

// ProtocolStatus reports reconciliation and detection readiness.
type ProtocolStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail parser reachability and schema/configuration health.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Protocol is the Axis schema for identifying a payload and selecting its
// parser. It does not deploy workloads or expose ports.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=protocols,singular=protocol,scope=Namespaced,categories=axis
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Protocol struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ProtocolSpec   `json:"spec"`
	Status ProtocolStatus `json:"status,omitempty"`
}

// ProtocolList contains Protocol objects.
//
// +kubebuilder:object:root=true
type ProtocolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Protocol `json:"items"`
}
