// Package parser defines the protocol-neutral contract used by Axis protocol
// components to publish parsed records.
package parser

import (
	"errors"
	"fmt"
	"time"
)

// Message is the record a Parser publishes to its output topic. It contains
// protocol facts and deliberately excludes business field names and semantic
// units; mapping systems translate element codes into storage or presentation
// schemas.
type Message struct {
	// MessageID identifies the parsed source frame. Ingestion may generate it
	// when the protocol parser does not provide one.
	MessageID string `json:"messageId,omitempty"`
	// Protocol is the name of the Protocol the Parser belongs to. Every Parser
	// of one Protocol reports the same value.
	Protocol string `json:"protocol"`
	// Parser is the name of the Parser that produced the record. Several
	// Parsers can belong to one Protocol; this field tells their records apart.
	Parser string `json:"parser"`
	// DeviceCode is the protocol-level station or device address.
	DeviceCode string `json:"deviceCode,omitempty"`
	// FunctionCode is the protocol message type without semantic mapping.
	FunctionCode string `json:"functionCode,omitempty"`
	// ReportTime is the time at which the device sent the frame.
	ReportTime time.Time `json:"reportTime"`
	// ObservedTime is the time to which the measurements apply.
	ObservedTime time.Time `json:"observedTime"`
	// ParserVersion identifies the parser implementation and decoding rules.
	ParserVersion string `json:"parserVersion,omitempty"`
	// Observations contains one record per decoded protocol element.
	Observations []Observation `json:"observations,omitempty"`
}

// Observation is one protocol element without business semantics.
type Observation struct {
	// ElementCode is the original protocol element identifier.
	ElementCode string `json:"elementCode"`
	// RawValue is the encoded value as carried by the frame.
	RawValue string `json:"rawValue,omitempty"`
	// Value is the protocol-decoded value after width and decimal-place
	// handling. It remains a string to avoid introducing parser-side numeric
	// conversion behavior.
	Value string `json:"value,omitempty"`
	// DecimalPlaces records the protocol-defined scaling used to decode Value.
	DecimalPlaces int `json:"decimalPlaces,omitempty"`
	// RawSegment is the complete encoded element segment for audit and replay.
	RawSegment string `json:"rawSegment,omitempty"`
	// Quality distinguishes decoded values from raw-only or invalid output.
	Quality string `json:"quality,omitempty"`
}

// Validate reports whether a parser record is routable and structurally sound.
func (message Message) Validate() error {
	if message.Protocol == "" {
		return errors.New("parser message protocol is required")
	}
	if message.Parser == "" {
		return errors.New("parser message parser is required")
	}
	if len(message.Observations) == 0 {
		return nil
	}
	for index, observation := range message.Observations {
		if err := observation.Validate(); err != nil {
			return fmt.Errorf("validate parser observation %d: %w", index, err)
		}
	}
	return nil
}

// Validate ensures every observation retains an original protocol element code
// and at least one representation of its value.
func (observation Observation) Validate() error {
	if observation.ElementCode == "" {
		return errors.New("element code is required")
	}
	if observation.RawValue == "" && observation.Value == "" && observation.RawSegment == "" {
		return errors.New("raw value, value or raw segment is required")
	}
	return nil
}
