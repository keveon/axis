package identify_test

import (
	"context"
	"testing"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

func protocol(namespace string, name string, value string, priority int32, bufferSize int32) v1alpha1.Protocol {
	timeout := metav1Duration(150 * time.Millisecond)
	return v1alpha1.Protocol{
		ObjectMeta: metav1Object(namespace, name),
		Spec: v1alpha1.ProtocolSpec{
			Header: []v1alpha1.HeaderField{
				{Name: "startMark", Offset: 0, Length: 2, Encoding: v1alpha1.HeaderFieldEncodingHex},
			},
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: value, Priority: &priority},
			},
			BufferSize:   &bufferSize,
			MatchTimeout: timeout,
			Image:        "registry.internal.example.com/axis/protocol-core:1.0.0",
		},
	}
}

func TestLookupProtocolPrioritizesAndScopesNamespaces(t *testing.T) {
	low := int32(10)
	high := int32(5)
	first := protocol("tenant-a", "first", "ABC", low, 4096)
	second := protocol("tenant-a", "second", "AB", high, 4096)
	other := protocol("tenant-b", "other", "AB", 1, 4096)
	repository := identify.NewStaticProtocolRepository(first, second, other)

	result, err := identify.LookupProtocol(context.Background(), repository, "tenant-a", []byte("ABCDEF"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result == nil || result.Protocol.Name != "second" {
		t.Fatalf("expected highest-priority match, got %#v", result)
	}

	result, err = identify.LookupProtocol(context.Background(), repository, "tenant-b", []byte("ABCDEF"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result == nil || result.Protocol.Name != "other" {
		t.Fatalf("expected namespace-scoped match, got %#v", result)
	}
}

func TestMatchProtocolRules(t *testing.T) {
	offset := int32(2)
	caseInsensitive := true
	tests := []struct {
		name    string
		rule    v1alpha1.ProtocolRule
		payload string
		want    bool
		wantErr bool
	}{
		{
			name:    "text prefix",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchPrefix, Value: "SL"},
			payload: "SL651",
			want:    true,
		},
		{
			name:    "case-insensitive prefix",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchPrefix, Value: "sl", CaseInsensitive: &caseInsensitive},
			payload: "SL651",
			want:    true,
		},
		{
			name:    "magic offset",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchMagic, Value: "65", Offset: &offset},
			payload: "AB651",
			want:    true,
		},
		{
			name:    "regex",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchRegex, Value: "^SL[0-9]+"},
			payload: "SL651",
			want:    true,
		},
		{
			name:    "base64",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchPrefix, Value: "AGs=", Encoding: v1alpha1.PayloadEncodingBase64},
			payload: "\x00kabc",
			want:    true,
		},
		{
			name:    "invalid regex",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchRegex, Value: "["},
			wantErr: true,
		},
		{
			name:    "invalid base64",
			rule:    v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchPrefix, Value: "!!", Encoding: v1alpha1.PayloadEncodingBase64},
			wantErr: true,
		},
		{
			name:    "unknown kind",
			rule:    v1alpha1.ProtocolRule{Kind: "Unknown", Value: "SL"},
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			matched, err := identify.MatchProtocolRule([]byte(test.payload), test.rule)
			if (err != nil) != test.wantErr {
				t.Fatalf("MatchProtocolRule() error = %v, want error %v", err, test.wantErr)
			}
			if !test.wantErr && matched != test.want {
				t.Fatalf("MatchProtocolRule() = %v, want %v", matched, test.want)
			}
		})
	}
}
