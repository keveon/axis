package identify_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"strings"
	"testing"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// singleByteReader hands the sniffer one byte per Read, reproducing a device
// connection that trickles its frame onto the wire. Feeding the whole payload
// in one shot would hide the requireBinary incomplete-payload defect.
type singleByteReader struct {
	source io.Reader
}

func (reader singleByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return reader.source.Read(p[:1])
}

// magicFrameProtocol builds a shared-header frame rule: the frame starts with
// 7E 7E and the qualifier at offset 2 distinguishes the variant.
func magicFrameProtocol(namespace string, name string, qualifierValue string, priority int32) v1alpha1.Protocol {
	shared := protocol(namespace, name, "fn4=", priority, 4096)
	shared.Spec.Rules[0].Kind = v1alpha1.ProtocolMatchMagic
	shared.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	shared.Spec.Rules[0].RequireBinary = []v1alpha1.BinaryRuleQualifier{
		{Offset: 2, Value: qualifierValue, Length: ptrInt32(1)},
	}
	return shared
}

// TestSniffProtocolByteByByteSharedHeaderVariants guards the requireBinary
// fix: a rule whose qualifier bytes have not arrived yet must stay pending
// instead of being excluded. The sniffer reads one byte at a time, so the
// qualifier byte at offset 2 is only decidable once the third byte arrives.
func TestSniffProtocolByteByByteSharedHeaderVariants(t *testing.T) {
	nwjc := magicFrameProtocol("default", "nwjc", "3Q==", 100)
	sl651 := magicFrameProtocol("default", "sl651", "AAA=", 110)

	tests := []struct {
		name       string
		repository identify.ProtocolRepository
		payload    string
		wantState  identify.SniffState
		wantProto  string
	}{
		{
			name:       "nwjc frame matches once its qualifier byte arrives",
			repository: identify.NewStaticProtocolRepository(nwjc),
			payload:    "\x7e\x7e\xdd\x11\x22",
			wantState:  identify.SniffMatched,
			wantProto:  "nwjc",
		},
		{
			name:       "nwjc frame wins while sl651 qualifier byte is pending",
			repository: identify.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\xdd\x11\x22",
			wantState:  identify.SniffMatched,
			wantProto:  "nwjc",
		},
		{
			name:       "sl651 frame wins on its qualifier byte",
			repository: identify.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\x00\x11\x22",
			wantState:  identify.SniffMatched,
			wantProto:  "sl651",
		},
		{
			name:       "frame matching neither qualifier is rejected",
			repository: identify.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\x11\x22\x33",
			wantState:  identify.SniffRejected,
			wantProto:  "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := identify.SniffProtocol(
				context.Background(),
				singleByteReader{source: strings.NewReader(test.payload)},
				test.repository,
				"default",
			)
			if err != nil {
				t.Fatalf("SniffProtocol() = %v", err)
			}
			if result.State != test.wantState {
				t.Fatalf("SniffProtocol() state = %s, want %s", result.State, test.wantState)
			}
			if test.wantState != identify.SniffMatched {
				return
			}
			if result.Protocol == nil || result.Protocol.Name != test.wantProto {
				t.Fatalf("selected %#v, want protocol %s", result.Protocol, test.wantProto)
			}
			// A rule that becomes decidable on the third byte must not hold
			// the connection for bytes it does not need.
			if len(result.Buffer) != 3 {
				t.Fatalf("sniffed %d bytes, want 3", len(result.Buffer))
			}
		})
	}
}

// realisticSl651FrameHex is a real 80-byte SL651-2014 hydrology frame with
// the telemetry station code masked. The 5-byte station address (BCD) appears
// twice — at offset 3 in the frame header and inside the body after the F1F1
// station-number element — and both occurrences are replaced with the
// placeholder 00 12 34 56 78 ("0012345678"). The trailing two bytes are the
// SL651 check code (CRC-16/MODBUS: poly 0x8005 reflected, init 0xFFFF, over
// the frame from 7E 7E through the ETX byte, high byte first); it was
// recomputed for the masked content so the frame stays self-consistent.
// Identification itself does not verify the check code.
const realisticSl651FrameHex = "7E7E010012345678000032003F02001A260617160055F1F1001234567848F0F02606171600392300042271361B000108371B000128272B00000028933B23000036583028000005764538121390039EA5"

func TestSniffProtocolByteByByteRealisticSl651Frame(t *testing.T) {
	frame, err := hex.DecodeString(realisticSl651FrameHex)
	if err != nil {
		t.Fatalf("decode realistic frame hex: %v", err)
	}
	if len(frame) != 80 {
		t.Fatalf("decoded %d bytes, want 80", len(frame))
	}
	if frame[0] != 0x7e || frame[1] != 0x7e {
		t.Fatalf("frame must start with the shared 7E 7E header")
	}
	// This device reports center-station address 01 at offset 2.
	if frame[2] != 0x01 {
		t.Fatalf("frame offset 2 = %#02x, want the center address 0x01", frame[2])
	}

	// The deployed sl651 rule qualifies on the center address this device
	// actually reports (01), not on the 00 used in the examples.
	sl651 := magicFrameProtocol("default", "sl651", "AQ==", 110)
	exampleNwjc := magicFrameProtocol("default", "nwjc", "3Q==", 100)
	exampleSl651 := magicFrameProtocol("default", "sl651", "AAA=", 110)

	tests := []struct {
		name       string
		repository identify.ProtocolRepository
		wantState  identify.SniffState
		wantProto  string
	}{
		{
			name:       "deployed qualifier matches the real center address",
			repository: identify.NewStaticProtocolRepository(sl651),
			wantState:  identify.SniffMatched,
			wantProto:  "sl651",
		},
		{
			name:       "example qualifiers exclude a center address they do not list",
			repository: identify.NewStaticProtocolRepository(exampleNwjc, exampleSl651),
			wantState:  identify.SniffRejected,
			wantProto:  "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := identify.SniffProtocol(
				context.Background(),
				singleByteReader{source: bytes.NewReader(frame)},
				test.repository,
				"default",
			)
			if err != nil {
				t.Fatalf("SniffProtocol() = %v", err)
			}
			if result.State != test.wantState {
				t.Fatalf("SniffProtocol() state = %s, want %s", result.State, test.wantState)
			}
			if test.wantState != identify.SniffMatched {
				return
			}
			if result.Protocol == nil || result.Protocol.Name != test.wantProto {
				t.Fatalf("selected %#v, want protocol %s", result.Protocol, test.wantProto)
			}
			if len(result.Buffer) != 3 {
				t.Fatalf("sniffed %d bytes, want 3", len(result.Buffer))
			}
		})
	}
}
