package identify_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

func regexProtocol(namespace string, name string, expression string) v1alpha1.Protocol {
	priority := int32(100)
	return v1alpha1.Protocol{
		ObjectMeta: metav1Object(namespace, name),
		Spec: v1alpha1.ProtocolSpec{
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchRegex, Value: expression, Priority: &priority},
			},
			Image: "registry.internal.example.com/axis/protocol-core:test",
		},
	}
}

// eofConn is a net.Conn whose Read returns EOF at once and whose deadline
// calls are accepted, so Sniff takes the deadline branch rather than a
// blocking read.
type eofConn struct{}

func (eofConn) Read([]byte) (int, error)          { return 0, io.EOF }
func (eofConn) Write(payload []byte) (int, error) { return len(payload), nil }
func (eofConn) Close() error                      { return nil }
func (eofConn) LocalAddr() net.Addr               { return nil }
func (eofConn) RemoteAddr() net.Addr              { return nil }
func (eofConn) SetDeadline(time.Time) error       { return nil }
func (eofConn) SetReadDeadline(time.Time) error   { return nil }
func (eofConn) SetWriteDeadline(time.Time) error  { return nil }

func TestCompiledRoutingTableRejectReasons(t *testing.T) {
	sl651 := protocol("default", "sl651", "\x7e\x7e", 100, 4096)
	sl651.Spec.Rules[0].Kind = v1alpha1.ProtocolMatchPrefix
	hj212 := protocol("default", "hj212", "##", 100, 4096)
	regex := regexProtocol("default", "regex", "^S.{20}")

	tests := []struct {
		name      string
		protocols []v1alpha1.Protocol
		source    io.Reader
		want      identify.RejectReason
	}{
		{
			name:      "every rule contradicted by the payload is NoMatch",
			protocols: []v1alpha1.Protocol{sl651, hj212},
			source:    strings.NewReader("garbage"),
			want:      identify.RejectNoMatch,
		},
		{
			name:      "a namespace without usable rules is NoMatch without reading",
			protocols: nil,
			source:    strings.NewReader("anything"),
			want:      identify.RejectNoMatch,
		},
		{
			name:      "a regex still pending at end of stream is MatchTimeout",
			protocols: []v1alpha1.Protocol{sl651, regex},
			source:    strings.NewReader("S" + strings.Repeat("x", 3)),
			want:      identify.RejectMatchTimeout,
		},
		{
			name:      "a regex still pending when the deadline hits is MatchTimeout",
			protocols: []v1alpha1.Protocol{sl651, regex},
			source:    eofConn{},
			want:      identify.RejectMatchTimeout,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			table := identify.CompileRoutingTable("default", test.protocols)
			result, err := table.Sniff(context.Background(), test.source)
			if err != nil {
				t.Fatalf("Sniff() = %v", err)
			}
			if result.State != identify.SniffRejected {
				t.Fatalf("State = %s, want %s", result.State, identify.SniffRejected)
			}
			if result.Reason != test.want {
				t.Fatalf("Reason = %s, want %s", result.Reason, test.want)
			}
		})
	}
}

// TestCompiledRoutingTableFullBufferEndsMatch pins that a full buffer ends
// the match immediately instead of waiting for the deadline. The source never
// ends, so the only way out is the buffer limit. A regex whose minimum length
// exceeds the buffer stays pending for the whole buffer, so the reason is
// MatchTimeout and every buffered byte is retained for the dead letter.
func TestCompiledRoutingTableFullBufferEndsMatch(t *testing.T) {
	sl651 := protocol("default", "sl651", "\x7e\x7e", 100, 16)
	regex := regexProtocol("default", "regex", "^S.{20}")

	table := identify.CompileRoutingTable("default", []v1alpha1.Protocol{sl651, regex})
	if table.BufferSize() != 16 {
		t.Fatalf("BufferSize() = %d, want 16", table.BufferSize())
	}
	result, err := table.Sniff(context.Background(), io.NopCloser(endlessReader{fill: 'S'}))
	if err != nil {
		t.Fatalf("Sniff() = %v", err)
	}
	if result.State != identify.SniffRejected || result.Reason != identify.RejectMatchTimeout {
		t.Fatalf("result = %s/%s, want Rejected/MatchTimeout", result.State, result.Reason)
	}
	if len(result.Buffer) != 16 {
		t.Fatalf("buffered %d bytes, want the full buffer 16", len(result.Buffer))
	}
}

// TestCompiledRoutingTableEarlyExclusionBeatsFullBuffer pins that a payload
// contradicting every non-regex rule is rejected on the first contradicting
// byte, long before the buffer fills.
func TestCompiledRoutingTableEarlyExclusionBeatsFullBuffer(t *testing.T) {
	sl651 := protocol("default", "sl651", "\x7e\x7e", 100, 16)
	table := identify.CompileRoutingTable("default", []v1alpha1.Protocol{sl651})
	result, err := table.Sniff(context.Background(), io.NopCloser(endlessReader{fill: 'g'}))
	if err != nil {
		t.Fatalf("Sniff() = %v", err)
	}
	if result.State != identify.SniffRejected || result.Reason != identify.RejectNoMatch {
		t.Fatalf("result = %s/%s, want Rejected/NoMatch", result.State, result.Reason)
	}
	if len(result.Buffer) != 1 {
		t.Fatalf("buffered %d bytes, want 1: the first byte already contradicts the rule", len(result.Buffer))
	}
}

// endlessReader yields the same byte forever and never returns EOF. It is
// only safe with a bounded buffer; the tests above set bufferSize to 16.
type endlessReader struct {
	fill byte
}

func (reader endlessReader) Read(payload []byte) (int, error) {
	for index := range payload {
		payload[index] = reader.fill
	}
	return len(payload), nil
}

// TestCompileRoutingTableSkipsInvalidProtocols pins that one Protocol with a
// broken rule does not take the namespace down: the others still match.
func TestCompileRoutingTableSkipsInvalidProtocols(t *testing.T) {
	broken := protocol("default", "broken", "not-base64!", 100, 4096)
	broken.Spec.Rules[0].Encoding = v1alpha1.PayloadEncodingBase64
	sl651 := protocol("default", "sl651", "\x7e\x7e", 100, 4096)

	table := identify.CompileRoutingTable("default", []v1alpha1.Protocol{broken, sl651})
	if names := protocolNames(table); len(names) != 1 || names[0] != "sl651" {
		t.Fatalf("table holds %v, want only sl651", names)
	}
	result, err := table.Sniff(context.Background(), io.NopCloser(strings.NewReader("\x7e\x7e01")))
	if err != nil {
		t.Fatalf("Sniff() = %v", err)
	}
	if result.State != identify.SniffMatched || result.Protocol.Name != "sl651" {
		t.Fatalf("result = %+v", result)
	}
}

func TestCompileRoutingTableScopesNamespaceAndAggregates(t *testing.T) {
	shorter := protocol("default", "shorter", "AB", 100, 1024)
	shorter.Spec.MatchTimeout = metav1Duration(150 * time.Millisecond)
	longer := protocol("default", "longer", "CD", 100, 8192)
	longer.Spec.MatchTimeout = metav1Duration(250 * time.Millisecond)
	other := protocol("tenant-b", "other", "EF", 100, 65536)

	table := identify.CompileRoutingTable("default", []v1alpha1.Protocol{shorter, longer, other})
	if table.MatchTimeout() != 150*time.Millisecond {
		t.Fatalf("MatchTimeout() = %s, want 150ms", table.MatchTimeout())
	}
	if table.BufferSize() != 8192 {
		t.Fatalf("BufferSize() = %d, want 8192", table.BufferSize())
	}
	if names := protocolNames(table); len(names) != 2 {
		t.Fatalf("table holds %v, want only the default namespace", names)
	}
}

func TestCompileRoutingTableDefaultsWhenUnset(t *testing.T) {
	unset := protocol("default", "unset", "AB", 100, 4096)
	unset.Spec.BufferSize = nil
	unset.Spec.MatchTimeout = nil

	table := identify.CompileRoutingTable("default", []v1alpha1.Protocol{unset})
	if table.MatchTimeout() != 5*time.Second {
		t.Fatalf("MatchTimeout() = %s, want the 5s default", table.MatchTimeout())
	}
	if table.BufferSize() != 4096 {
		t.Fatalf("BufferSize() = %d, want the 4096 default", table.BufferSize())
	}
	if table.Empty() {
		t.Fatal("Empty() = true for a table with one usable Protocol")
	}
	if !identify.CompileRoutingTable("default", nil).Empty() {
		t.Fatal("Empty() = false for a table without Protocols")
	}
}

func protocolNames(table *identify.CompiledRoutingTable) []string {
	names := make([]string, 0)
	for _, item := range table.Protocols() {
		names = append(names, item.Name)
	}
	return names
}

// TestRegexMinLenCountsSingleRuneAtoms pins the minimum length of Regex
// rules that contain character classes or the dot. Before the fix these
// atoms counted as zero bytes, so a rule like ^S.{20} reported a minimum of
// 1 and was excluded after the first byte instead of staying pending until
// 21 bytes had arrived.
func TestRegexMinLenCountsSingleRuneAtoms(t *testing.T) {
	tests := []struct {
		expression string
		want       int
	}{
		{expression: "^S", want: 1},
		{expression: "SENSOR", want: 6},
		{expression: "^S.{20}", want: 21},
		{expression: "^S[0-9]{20}", want: 21},
		{expression: "^S\\d{20}", want: 21},
		{expression: "^S.{20}X", want: 22},
		{expression: "^S.*", want: 1},
		{expression: "^(A|BC)", want: 1},
	}
	for _, test := range tests {
		t.Run(test.expression, func(t *testing.T) {
			priority := int32(100)
			item := v1alpha1.Protocol{
				ObjectMeta: metav1Object("default", "regex"),
				Spec: v1alpha1.ProtocolSpec{
					Rules: []v1alpha1.ProtocolRule{
						{Kind: v1alpha1.ProtocolMatchRegex, Value: test.expression, Priority: &priority},
					},
					Image: "registry.internal.example.com/axis/protocol-core:test",
				},
			}
			// One byte short of the minimum: the rule must stay pending.
			short := strings.Repeat("S", max(test.want-1, 0))
			matched, err := identify.MatchProtocolRule([]byte(short), item.Spec.Rules[0])
			if !errors.Is(err, identify.ErrIncompletePayload) {
				t.Fatalf("MatchProtocolRule(%d bytes) = %v, want ErrIncompletePayload", len(short), err)
			}
			if matched {
				t.Fatal("rule matched before its minimum length")
			}
			// At the minimum the rule is decidable.
			full := strings.Repeat("S", test.want)
			if _, err := identify.MatchProtocolRule([]byte(full), item.Spec.Rules[0]); errors.Is(err, identify.ErrIncompletePayload) {
				t.Fatalf("MatchProtocolRule(%d bytes) still incomplete, want decidable", len(full))
			}
		})
	}
}
