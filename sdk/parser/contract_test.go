package parser_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/keveon/axis/sdk/parser"
)

func TestMessageJSONContract(t *testing.T) {
	reportTime := time.Date(2020, 3, 21, 15, 30, 57, 0, time.UTC)
	observedTime := time.Date(2020, 3, 21, 15, 30, 0, 0, time.UTC)
	message := parser.Message{
		MessageID:     "frame-1",
		Protocol:      "sl651",
		Parser:        "standard",
		DeviceCode:    "0011111112",
		FunctionCode:  "30",
		ReportTime:    reportTime,
		ObservedTime:  observedTime,
		ParserVersion: "standard.v1",
		Observations: []parser.Observation{{
			ElementCode: "39",
			// SL651-2014 element 39 22 00009836: identifier 39, length-info
			// 0x22 (4 bytes, 2 decimal places), value 00009836 -> 98.36.
			RawValue:      "00009836",
			Value:         "98.36",
			DecimalPlaces: 2,
			RawSegment:    "392200009836",
			Quality:       "decoded",
		}},
	}
	payload, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("marshal message: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("unmarshal message: %v", err)
	}
	for _, key := range []string{"protocol", "parser", "reportTime", "observedTime", "elementCode", "rawValue", "value"} {
		if _, found := findKey(document, key); !found {
			t.Fatalf("JSON payload %s is missing key %q", payload, key)
		}
	}
	if document["parser"] != "standard" {
		t.Fatalf("parser = %v, want standard", document["parser"])
	}
	if _, found := findKey(document, "unit"); found {
		t.Fatal("parser message must not contain a semantic unit field")
	}
	var decoded parser.Message
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode message: %v", err)
	}
	if !decoded.ReportTime.Equal(reportTime) {
		t.Fatalf("report time = %s, want %s", decoded.ReportTime, reportTime)
	}
	if !decoded.ObservedTime.Equal(observedTime) {
		t.Fatalf("observed time = %s, want %s", decoded.ObservedTime, observedTime)
	}
}

func TestMessageValidation(t *testing.T) {
	valid := parser.Message{Protocol: "sl651", Parser: "standard"}
	if err := valid.Validate(); err != nil {
		t.Fatalf("validate heartbeat-like message: %v", err)
	}
	missingParser := parser.Message{Protocol: "sl651"}
	if err := missingParser.Validate(); err == nil || !strings.Contains(err.Error(), "parser is required") {
		t.Fatalf("validate message without parser = %v, want parser required error", err)
	}
	invalid := parser.Message{
		Protocol:     "sl651",
		Parser:       "standard",
		Observations: []parser.Observation{{Value: "98.36"}},
	}
	err := invalid.Validate()
	if err == nil || !strings.Contains(err.Error(), "element code is required") {
		t.Fatalf("validate invalid observation = %v, want element code error", err)
	}
}

func findKey(document map[string]any, wanted string) (any, bool) {
	if value, found := document[wanted]; found {
		return value, true
	}
	for _, value := range document {
		if nested, ok := value.(map[string]any); ok {
			if result, found := findKey(nested, wanted); found {
				return result, true
			}
		}
		if items, ok := value.([]any); ok {
			for _, item := range items {
				if nested, ok := item.(map[string]any); ok {
					if result, found := findKey(nested, wanted); found {
						return result, true
					}
				}
			}
		}
	}
	return nil, false
}
