package ingress_test

import (
	"testing"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/ingress"
)

func TestSharedHeaderVariantRequiresFrameQualifier(t *testing.T) {
	base := protocol("default", "sl651", "fn4=", 110, 4096)
	base.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	base.Spec.Rules[0].RequireBinary = []v1alpha1.BinaryRuleQualifier{
		{Offset: 2, Value: "AAA=", Length: ptrInt32(1)},
	}
	variant := protocol("default", "nwjc", "fn4=", 100, 4096)
	variant.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	variant.Spec.Rules[0].RequireBinary = []v1alpha1.BinaryRuleQualifier{
		{Offset: 2, Value: "3Q==", Length: ptrInt32(1)},
	}
	repository := ingress.NewStaticProtocolRepository(variant, base)

	tests := []struct {
		name    string
		payload string
		want    string
	}{
		{name: "base hydrology frame", payload: "\x7e\x7e\x00\x11\x22", want: "sl651"},
		{name: "Beijing nwjc frame", payload: "\x7e\x7e\xdd\x11\x22", want: "nwjc"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := ingress.LookupProtocol(nil, repository, "default", []byte(test.payload))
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
