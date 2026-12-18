package identify_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// TestSharedHeaderWithQualifiersSelectsByPriority exercises two synthetic
// members of one frame family told apart by a requireBinary qualifier. It
// verifies the algorithm only; real Protocols sharing a frame header are not
// separated this way (docs/design.md 4.3).
func TestSharedHeaderWithQualifiersSelectsByPriority(t *testing.T) {
	base := protocol("default", "base", "fn4=", 110, 4096)
	base.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	base.Spec.Rules[0].RequireBinary = []v1alpha1.BinaryRuleQualifier{
		{Offset: 2, Value: "AAA=", Length: ptrInt32(1)},
	}
	variant := protocol("default", "variant", "fn4=", 100, 4096)
	variant.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	variant.Spec.Rules[0].RequireBinary = []v1alpha1.BinaryRuleQualifier{
		{Offset: 2, Value: "3Q==", Length: ptrInt32(1)},
	}
	repository := identify.NewStaticProtocolRepository(variant, base)

	tests := []struct {
		name    string
		payload string
		want    string
	}{
		{name: "base frame", payload: "\x7e\x7e\x00\x11\x22", want: "base"},
		{name: "variant frame", payload: "\x7e\x7e\xdd\x11\x22", want: "variant"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := identify.LookupProtocol(nil, repository, "default", []byte(test.payload))
			if err != nil {
				t.Fatalf("LookupProtocol() = %v", err)
			}
			if result == nil || result.Protocol.Name != test.want {
				t.Fatalf("selected %#v, want %s", result, test.want)
			}
		})
	}
}

func ptrInt32(value int32) *int32 {
	return &value
}

func TestSniffProtocolWaitsForIncompleteHigherPriorityRule(t *testing.T) {
	regexProtocol := protocol("default", "regex", "^S", 5, 4096)
	regexProtocol.Spec.Rules[0] = v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchRegex, Value: "^S", Priority: ptrInt32(5)}
	prefixProtocol := protocol("default", "prefix", "SENSOR", 10, 4096)
	repository := identify.NewStaticProtocolRepository(regexProtocol, prefixProtocol)

	result, err := identify.SniffProtocol(context.Background(), io.NopCloser(strings.NewReader("SENSORBODY")), repository, "default")
	if err != nil {
		t.Fatalf("SniffProtocol() = %v", err)
	}
	if result.State != identify.SniffMatched || result.Protocol == nil {
		t.Fatalf("SniffProtocol() state = %s, want matched", result.State)
	}
	if len(result.Buffer) != len("SENSOR") {
		t.Fatalf("sniffed %d bytes, want %d before accepting a match", len(result.Buffer), len("SENSOR"))
	}
	if result.Protocol.Name != "regex" {
		t.Fatalf("selected %s, want regex by priority", result.Protocol.Name)
	}
}

func TestSniffProtocolRejectsWhenAllRulesAreExcluded(t *testing.T) {
	slow := protocol("default", "slow", "SENSOR", 1, 4096)
	slow.Spec.MatchTimeout = metav1Duration(3 * time.Second)
	repository := identify.NewStaticProtocolRepository(slow)

	start := time.Now()
	result, err := identify.SniffProtocol(context.Background(), io.NopCloser(strings.NewReader("XYZ")), repository, "default")
	if err != nil {
		t.Fatalf("SniffProtocol() = %v", err)
	}
	if result.State != identify.SniffRejected {
		t.Fatalf("SniffProtocol() state = %s, want rejected", result.State)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("rejection took %s, want immediate rejection", elapsed)
	}
}
