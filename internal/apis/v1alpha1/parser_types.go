package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ParserSpec declares one protocol variant: a process that hosts both a
// Detector, which tells the core process whether a frame belongs to it, and
// a Codec, which parses the frame and publishes the result.
type ParserSpec struct {
	// ProtocolRef names the Protocol this Parser belongs to. It must exist
	// in the Parser's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	ProtocolRef string `json:"protocolRef"`

	// Priority orders Parsers when more than one claims the same frame; the
	// lowest value wins and ties are broken by namespace/name.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000000
	// +optional
	Priority *int32 `json:"priority,omitempty"`

	// Image is the Parser image. It hosts both the Detector and the Codec.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`

	// Port is the Codec listen port. The Parser reports it when registering.
	// +kubebuilder:default=9000
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Port *int32 `json:"port,omitempty"`

	// Replicas is the desired number of Parser Pods. Each Pod registers on
	// its own, so losing one registration only removes that endpoint.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Resources are the Parser resource requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// Env holds settings specific to this variant, for example a station
	// list a Detector consults. Operator-injected AXIS_* variables must not
	// be set here.
	// +optional
	// +listType=map
	// +listMapKey=name
	Env []corev1.EnvVar `json:"env,omitempty"`

	// OutputTopic is where the Codec publishes parsed records. Defaults to
	// axis.<namespace>.<protocol>.<parser>.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)*$`
	// +optional
	OutputTopic *string `json:"outputTopic,omitempty"`
}

// ParserStatus reports whether the Parser resolves, is deployed and is
// registered with its Protocol's core process.
type ParserStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail reference resolution, deployment and registration.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Parser is the Axis schema for an independently deployed protocol variant.
// On startup it registers with the core process of its Protocol and keeps
// that connection open for the lifetime of the Pod.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=parsers,singular=parser,scope=Namespaced,categories=axis
// +kubebuilder:printcolumn:name="Protocol",type="string",JSONPath=".spec.protocolRef"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Parser struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ParserSpec   `json:"spec"`
	Status ParserStatus `json:"status,omitempty"`
}

// ParserList contains Parser objects.
//
// +kubebuilder:object:root=true
type ParserList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Parser `json:"items"`
}
