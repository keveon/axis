package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Transport selects the device-facing transport of a Receiver or Protocol.
//
// +kubebuilder:validation:Enum=TCP;UDP
type Transport string

const (
	// TransportTCP accepts TCP connections.
	TransportTCP Transport = "TCP"
	// TransportUDP accepts UDP datagrams.
	TransportUDP Transport = "UDP"
)

// ReceiverSpec declares a listening port and where its connections go.
type ReceiverSpec struct {
	// Port is the device-facing port. The Operator exposes it on a Service
	// with the same port as targetPort.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// Transport is the device-facing transport. It must match the
	// referenced Protocol when protocolRef is set.
	// +kubebuilder:default=TCP
	Transport Transport `json:"transport,omitempty"`

	// ProtocolRef pins every connection to one Protocol, bypassing the
	// Dispatcher. The core process of that Protocol still chooses a Parser.
	// When empty, connections go to the Dispatcher.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	ProtocolRef *string `json:"protocolRef,omitempty"`
}

// ReceiverStatus reports whether the referenced Protocol and the Dispatcher
// are usable.
type ReceiverStatus struct {
	// ObservedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions detail protocol resolution and Dispatcher availability.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Receiver is the Axis schema for one listening port. It contains no
// protocol knowledge and never matches rules.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=receivers,singular=receiver,scope=Namespaced,categories=axis
// +kubebuilder:printcolumn:name="Port",type="integer",JSONPath=".spec.port"
// +kubebuilder:printcolumn:name="Protocol",type="string",JSONPath=".spec.protocolRef"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type Receiver struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ReceiverSpec   `json:"spec"`
	Status ReceiverStatus `json:"status,omitempty"`
}

// ReceiverList contains Receiver objects.
//
// +kubebuilder:object:root=true
type ReceiverList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Receiver `json:"items"`
}
