package identify_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// sl651Header declares the SL651 fixed header: start mark, center address,
// station address, password, function code, body length and body start mark.
func sl651Header() []v1alpha1.HeaderField {
	return []v1alpha1.HeaderField{
		{Name: "startMark", Offset: 0, Length: 2, Encoding: v1alpha1.HeaderFieldEncodingHex},
		{Name: "centerAddress", Offset: 2, Length: 1},
		{Name: "stationAddress", Offset: 3, Length: 5},
		{Name: "password", Offset: 8, Length: 2},
		{Name: "functionCode", Offset: 10, Length: 1},
		{Name: "bodyLength", Offset: 11, Length: 2},
		{Name: "bodyStartMark", Offset: 13, Length: 1},
	}
}

func headerProtocol(name string, fields ...v1alpha1.HeaderField) *v1alpha1.Protocol {
	return &v1alpha1.Protocol{
		ObjectMeta: metav1Object("default", name),
		Spec: v1alpha1.ProtocolSpec{
			Header: fields,
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchMagic, Value: "7e7e", Offset: ptrInt32(0)},
			},
			Image: "registry.internal.example.com/axis/protocol-core:1.0.0",
		},
	}
}

func TestCompileHeaderParsesSL651Fields(t *testing.T) {
	compiled, err := identify.CompileHeader(headerProtocol("sl651", sl651Header()...))
	if err != nil {
		t.Fatalf("CompileHeader() = %v", err)
	}
	if compiled.Size() != 14 {
		t.Fatalf("Size() = %d, want 14", compiled.Size())
	}
	names := compiled.Fields()
	if len(names) != 7 || names[0] != "startMark" || names[6] != "bodyStartMark" {
		t.Fatalf("Fields() = %v", names)
	}

	// SL651 layout: 7E 7E | 01 | 00 12 34 56 78 | 00 00 | 32 | 00 26 | 02
	frame := []byte{0x7e, 0x7e, 0x01, 0x00, 0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x32, 0x00, 0x26, 0x02, 0xf1, 0xf1}
	fields, err := compiled.Parse(frame)
	if err != nil {
		t.Fatalf("Parse() = %v", err)
	}
	want := map[string]string{
		"startMark":      "7e7e",
		"centerAddress":  "01",
		"stationAddress": "0012345678",
		"password":       "0000",
		"functionCode":   "32",
		"bodyLength":     "0026",
		"bodyStartMark":  "02",
	}
	for name, value := range want {
		if fields[name] != value {
			t.Errorf("fields[%s] = %q, want %q", name, fields[name], value)
		}
	}
}

func TestCompileHeaderRejectsOverlappingFields(t *testing.T) {
	_, err := identify.CompileHeader(headerProtocol("overlap",
		v1alpha1.HeaderField{Name: "station", Offset: 3, Length: 5},
		v1alpha1.HeaderField{Name: "password", Offset: 7, Length: 2},
	))
	if err == nil || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("CompileHeader() = %v, want overlap error", err)
	}
}

func TestCompileHeaderRejectsDuplicateNames(t *testing.T) {
	_, err := identify.CompileHeader(headerProtocol("duplicate",
		v1alpha1.HeaderField{Name: "station", Offset: 0, Length: 1},
		v1alpha1.HeaderField{Name: "station", Offset: 1, Length: 1},
	))
	if err == nil || !strings.Contains(err.Error(), "duplicate name") {
		t.Fatalf("CompileHeader() = %v, want duplicate name error", err)
	}
}

func TestCompileHeaderRejectsFieldBeyondBufferSize(t *testing.T) {
	protocol := headerProtocol("toolong",
		v1alpha1.HeaderField{Name: "big", Offset: 4090, Length: 10},
	)
	if _, err := identify.CompileHeader(protocol); err == nil {
		t.Fatal("CompileHeader() accepted a field beyond bufferSize")
	}

	protocol.Spec.BufferSize = ptrInt32(8192)
	if _, err := identify.CompileHeader(protocol); err != nil {
		t.Fatalf("CompileHeader() with larger bufferSize = %v", err)
	}
}

func TestCompileHeaderRejectsUnknownEncoding(t *testing.T) {
	_, err := identify.CompileHeader(headerProtocol("encoding",
		v1alpha1.HeaderField{Name: "x", Offset: 0, Length: 1, Encoding: "Rot13"},
	))
	if err == nil {
		t.Fatal("Encoding=Rot13 unexpectedly accepted")
	}
}

func TestParseWaitsForCompleteHeader(t *testing.T) {
	compiled, err := identify.CompileHeader(headerProtocol("sl651", sl651Header()...))
	if err != nil {
		t.Fatalf("CompileHeader() = %v", err)
	}
	for _, size := range []int{0, 1, 13} {
		if _, err := compiled.Parse(make([]byte, size)); !errors.Is(err, identify.ErrIncompleteHeader) {
			t.Errorf("Parse(%d bytes) = %v, want ErrIncompleteHeader", size, err)
		}
	}
	if _, err := compiled.Parse(make([]byte, 14)); err != nil {
		t.Fatalf("Parse(14 zero bytes) = %v", err)
	}
}

func TestParseRejectsNonBCDBytes(t *testing.T) {
	compiled, err := identify.CompileHeader(headerProtocol("sl651", sl651Header()...))
	if err != nil {
		t.Fatalf("CompileHeader() = %v", err)
	}
	// Password bytes 0xAB 0xCD are not BCD.
	frame := []byte{0x7e, 0x7e, 0x01, 0x00, 0x12, 0x34, 0x56, 0x78, 0xAB, 0xCD, 0x32, 0x00, 0x26, 0x02}
	_, err = compiled.Parse(frame)
	if !errors.Is(err, identify.ErrInvalidHeaderBytes) {
		t.Fatalf("Parse() = %v, want ErrInvalidHeaderBytes", err)
	}
}

func TestParseRendersASCIIAndHex(t *testing.T) {
	compiled, err := identify.CompileHeader(headerProtocol("hj212",
		v1alpha1.HeaderField{Name: "startMark", Offset: 0, Length: 2, Encoding: v1alpha1.HeaderFieldEncodingASCII},
		v1alpha1.HeaderField{Name: "raw", Offset: 2, Length: 2, Encoding: v1alpha1.HeaderFieldEncodingHex},
	))
	if err != nil {
		t.Fatalf("CompileHeader() = %v", err)
	}
	fields, err := compiled.Parse([]byte("##\x01\x02"))
	if err != nil {
		t.Fatalf("Parse() = %v", err)
	}
	if fields["startMark"] != "##" || fields["raw"] != "0102" {
		t.Fatalf("fields = %v", fields)
	}
}
