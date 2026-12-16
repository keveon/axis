package ingress_test

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/ingress"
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
		repository ingress.ProtocolRepository
		payload    string
		wantState  ingress.SniffState
		wantProto  string
	}{
		{
			name:       "nwjc frame matches once its qualifier byte arrives",
			repository: ingress.NewStaticProtocolRepository(nwjc),
			payload:    "\x7e\x7e\xdd\x11\x22",
			wantState:  ingress.SniffMatched,
			wantProto:  "nwjc",
		},
		{
			name:       "nwjc frame wins while sl651 qualifier byte is pending",
			repository: ingress.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\xdd\x11\x22",
			wantState:  ingress.SniffMatched,
			wantProto:  "nwjc",
		},
		{
			name:       "sl651 frame wins on its qualifier byte",
			repository: ingress.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\x00\x11\x22",
			wantState:  ingress.SniffMatched,
			wantProto:  "sl651",
		},
		{
			name:       "frame matching neither qualifier is rejected",
			repository: ingress.NewStaticProtocolRepository(nwjc, sl651),
			payload:    "\x7e\x7e\x11\x22\x33",
			wantState:  ingress.SniffRejected,
			wantProto:  "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := ingress.SniffProtocol(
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
			if test.wantState != ingress.SniffMatched {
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
