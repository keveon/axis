package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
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

// HeaderFieldEncoding defines how the core process decodes a header field
// into the string handed to Detectors.
//
// +kubebuilder:validation:Enum=BCD;Hex;ASCII
type HeaderFieldEncoding string

const (
	// HeaderFieldEncodingBCD renders each nibble as one decimal digit, so a
	// 5-byte station address becomes 10 characters.
	HeaderFieldEncodingBCD HeaderFieldEncoding = "BCD"
	// HeaderFieldEncodingHex renders each byte as two lower-case hex digits.
	HeaderFieldEncodingHex HeaderFieldEncoding = "Hex"
	// HeaderFieldEncodingASCII renders the bytes as an ASCII string.
	HeaderFieldEncodingASCII HeaderFieldEncoding = "ASCII"
)

// HeaderField declares one field of the frame header shared by every Parser
// of a Protocol. The core process peeks at these bytes without consuming
// them, so the Codec still receives the complete original frame.
type HeaderField struct {
	// Name identifies the field in the fields object sent to Detectors. It
	// must be unique within the Protocol and start with a lower-case letter
	// so it can be used as a JSON key by any language.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z][A-Za-z0-9_]*$`
	Name string `json:"name"`

	// Offset is the zero-based byte offset of the field in the frame.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=4095
	Offset int32 `json:"offset"`

	// Length is the field width in bytes.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4096
	Length int32 `json:"length"`

	// Encoding selects how the bytes are rendered for Detectors.
	// +kubebuilder:default=BCD
	// +optional
	Encoding HeaderFieldEncoding `json:"encoding,omitempty"`
}

// DetectorConfig bounds the core process's interaction with Parsers.
type DetectorConfig struct {
	// Timeout is how long the core process waits for every Detector to
	// answer. A Detector that has not answered in time is treated as not
	// claiming the frame.
	// +kubebuilder:default="200ms"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m))+$`
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// MaxFrameBytes is the maximum number of raw frame bytes handed to
	// Detectors alongside the parsed fields. A larger prefix lets a Detector
	// decide from frame content instead of station configuration. Values
	// beyond the bufio default buffer are of no use; 4096 is the ceiling.
	// +kubebuilder:default=64
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4096
	// +optional
	MaxFrameBytes *int32 `json:"maxFrameBytes,omitempty"`
}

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

// ProtocolSpec declares a frame-header family: how the Dispatcher recognizes
// it among other Protocols, where the fields of its header live, and how the
// core process that owns the Parser registry is deployed.
type ProtocolSpec struct {
	// Transport selects the device-facing transport. It decides the input
	// framing injected into Parsers and must match the Receiver.
	// +kubebuilder:default=TCP
	// +kubebuilder:validation:Enum=TCP;UDP
	Transport string `json:"transport,omitempty"`

	// Header declares the frame header shared by every Parser of this
	// Protocol. The core process peeks at it for every connection and hands
	// the parsed fields to Detectors. A different header is a different
	// Protocol.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	Header []HeaderField `json:"header"`

	// Rules contains at least one positive detection rule used by the
	// Dispatcher to choose this Protocol among the others in the namespace.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Rules []ProtocolRule `json:"rules"`

	// Image is the core process image. Axis ships one generic image for all
	// Protocols; it contains no protocol-specific parsing.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`

	// Replicas is the number of core process Pods. It must be 1: Parsers
	// register through Service/<protocol>, and with more replicas each Pod
	// would hold a different registry.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Resources are the core process resource requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// Env holds settings for the core process only. Variant-specific
	// configuration belongs to the Parser.
	// +optional
	// +listType=map
	// +listMapKey=name
	Env []corev1.EnvVar `json:"env,omitempty"`

	// Detector bounds the Detector round.
	// +optional
	Detector DetectorConfig `json:"detector,omitempty"`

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
}

// ProtocolStatus reports reconciliation and detection readiness.
type ProtocolStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ServiceName is the name of the Service in front of the core process.
	// It equals the Protocol name.
	// +optional
	ServiceName string `json:"serviceName,omitempty"`

	// Conditions detail header, rule and deployment health.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Protocol is the Axis schema for a frame-header family. The Operator deploys
// its core process, which pre-parses the header, asks the registered Parsers'
// Detectors and hands the connection to the winning Codec.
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
