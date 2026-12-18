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

// TestLookupProtocolEvaluatesEveryRuleOfEveryProtocol pins down that the
// match unit is the rule: every rule of every Protocol is a candidate, so a
// lower-priority (numerically smaller) rule declared after a matching rule
// still wins.
func TestLookupProtocolEvaluatesEveryRuleOfEveryProtocol(t *testing.T) {
	declaredFirst := int32(110)
	declaredSecond := int32(100)
	protocol := v1alpha1.Protocol{
		ObjectMeta: metav1Object("default", "variants"),
		Spec: v1alpha1.ProtocolSpec{
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "AB", Priority: &declaredFirst},
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "ABC", Priority: &declaredSecond},
			},
		},
	}
	repository := identify.NewStaticProtocolRepository(protocol)

	result, err := identify.LookupProtocol(context.Background(), repository, "default", []byte("ABCDEF"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result == nil || result.Rule == nil || result.Rule.Value != "ABC" {
		t.Fatalf("selected %#v, want the priority-100 rule declared second", result)
	}
}

// TestLookupProtocolTieBreaksByProtocolName pins the deterministic tie-break:
// equal priorities go to the Protocol whose name sorts first.
func TestLookupProtocolTieBreaksByProtocolName(t *testing.T) {
	zulu := protocol("default", "zulu", "AB", 100, 4096)
	alpha := protocol("default", "alpha", "AB", 100, 4096)
	repository := identify.NewStaticProtocolRepository(zulu, alpha)

	result, err := identify.LookupProtocol(context.Background(), repository, "default", []byte("ABCDEF"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result == nil || result.Protocol.Name != "alpha" {
		t.Fatalf("selected %#v, want protocol alpha by name order", result)
	}
}

// TestLookupProtocolTieBreaksByRuleDeclarationOrder pins the last tie-break:
// within one Protocol, equal-priority matching rules resolve to the one
// declared first.
func TestLookupProtocolTieBreaksByRuleDeclarationOrder(t *testing.T) {
	priority := int32(100)
	protocol := v1alpha1.Protocol{
		ObjectMeta: metav1Object("default", "variants"),
		Spec: v1alpha1.ProtocolSpec{
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "AB", Priority: &priority},
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "ABC", Priority: &priority},
			},
		},
	}
	repository := identify.NewStaticProtocolRepository(protocol)

	result, err := identify.LookupProtocol(context.Background(), repository, "default", []byte("ABCDEF"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result == nil || result.Rule == nil || result.Rule.Value != "AB" {
		t.Fatalf("selected %#v, want the rule declared first", result)
	}
}

// TestLookupProtocolDefersWhileRulePending pins the three-state behavior in
// the shared evaluation: a rule that matched is not selected while another
// rule is still pending, because a higher-priority rule may still win.
func TestLookupProtocolDefersWhileRulePending(t *testing.T) {
	low := int32(10)
	high := int32(100)
	protocol := v1alpha1.Protocol{
		ObjectMeta: metav1Object("default", "variants"),
		Spec: v1alpha1.ProtocolSpec{
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "ABCD", Priority: &low},
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: "AB", Priority: &high},
			},
		},
	}
	repository := identify.NewStaticProtocolRepository(protocol)

	result, err := identify.LookupProtocol(context.Background(), repository, "default", []byte("ABC"))
	if err != nil {
		t.Fatalf("LookupProtocol() = %v", err)
	}
	if result != nil {
		t.Fatalf("selected %#v, want nil while the priority-10 rule is pending", result)
	}
}

// TestMatchProtocolRulePendingUntilQualifierBytesArrive pins that a rule with
// requireBinary stays pending until every qualifier's offset+length window
// has arrived, even when the rule's own kind is already decidable.
func TestMatchProtocolRulePendingUntilQualifierBytesArrive(t *testing.T) {
	rule := v1alpha1.ProtocolRule{
		Kind:     v1alpha1.ProtocolMatchMagic,
		Value:    "fn4=",
		Encoding: v1alpha1.PayloadEncodingBase64,
		RequireBinary: []v1alpha1.BinaryRuleQualifier{
			{Offset: 4, Value: "3QAA", Length: ptrInt32(2)},
		},
	}
	matched, err := identify.MatchProtocolRule([]byte("\x7e\x7e\xdd\x11\x22"), rule)
	if !errors.Is(err, identify.ErrIncompletePayload) {
		t.Fatalf("MatchProtocolRule() error = %v, want ErrIncompletePayload", err)
	}
	if matched {
		t.Fatal("MatchProtocolRule() matched, want pending")
	}
	matched, err = identify.MatchProtocolRule([]byte("\x7e\x7e\xdd\x11\xdd\x00"), rule)
	if err != nil {
		t.Fatalf("MatchProtocolRule() = %v", err)
	}
	if !matched {
		t.Fatal("MatchProtocolRule() = false, want match once the qualifier window arrived")
	}
}

// TestMatchProtocolRulePendingWindowUsesLargestQualifier pins that the
// minimum byte count takes the largest offset+length across qualifiers.
func TestMatchProtocolRulePendingWindowUsesLargestQualifier(t *testing.T) {
	rule := v1alpha1.ProtocolRule{
		Kind:  v1alpha1.ProtocolMatchPrefix,
		Value: "AB",
		RequireBinary: []v1alpha1.BinaryRuleQualifier{
			{Offset: 2, Value: "3Q==", Length: ptrInt32(1)},
			{Offset: 5, Value: "3QAA", Length: ptrInt32(3)},
		},
	}
	// Seven bytes satisfy the first qualifier but not the second window.
	if _, err := identify.MatchProtocolRule([]byte("AB\xdd\x11\x22\xdd\x00"), rule); !errors.Is(err, identify.ErrIncompletePayload) {
		t.Fatalf("MatchProtocolRule() error = %v, want ErrIncompletePayload at 7 bytes", err)
	}
	matched, err := identify.MatchProtocolRule([]byte("AB\xdd\x11\x22\xdd\x00\x00"), rule)
	if err != nil {
		t.Fatalf("MatchProtocolRule() = %v", err)
	}
	if !matched {
		t.Fatal("MatchProtocolRule() = false, want match at 8 bytes")
	}
}

// TestMatchProtocolRuleExcludesPrefixOnContradiction pins early exclusion: a
// Prefix rule is dropped as soon as an arrived byte contradicts it, instead
// of staying pending.
func TestMatchProtocolRuleExcludesPrefixOnContradiction(t *testing.T) {
	rule := v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchPrefix, Value: "ABC"}
	matched, err := identify.MatchProtocolRule([]byte("ABX"), rule)
	if err != nil {
		t.Fatalf("MatchProtocolRule() = %v", err)
	}
	if matched {
		t.Fatal("MatchProtocolRule() = true, want excluded")
	}
}

// TestMatchProtocolRuleExcludesMagicOnContradiction pins early exclusion for
// Magic rules whose contradicting byte sits at the offset.
func TestMatchProtocolRuleExcludesMagicOnContradiction(t *testing.T) {
	offset := int32(2)
	rule := v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchMagic, Value: "3Q==", Encoding: v1alpha1.PayloadEncodingBase64, Offset: &offset}
	matched, err := identify.MatchProtocolRule([]byte("\x7e\x7e\xcc"), rule)
	if err != nil {
		t.Fatalf("MatchProtocolRule() = %v", err)
	}
	if matched {
		t.Fatal("MatchProtocolRule() = true, want excluded")
	}
}

// TestMatchProtocolRulePendingBeforeMagicOffset pins that a Magic rule whose
// offset has not been reached stays pending instead of being excluded.
func TestMatchProtocolRulePendingBeforeMagicOffset(t *testing.T) {
	offset := int32(2)
	rule := v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchMagic, Value: "3Q==", Encoding: v1alpha1.PayloadEncodingBase64, Offset: &offset}
	if _, err := identify.MatchProtocolRule([]byte("\x7e"), rule); !errors.Is(err, identify.ErrIncompletePayload) {
		t.Fatalf("MatchProtocolRule() error = %v, want ErrIncompletePayload", err)
	}
}

// TestMatchProtocolRuleRegexStaysPendingBeforeMinLength pins that a Regex
// rule cannot be excluded on partial input: it stays pending until its
// minimum byte count arrives, and only then excludes on a mismatch.
func TestMatchProtocolRuleRegexStaysPendingBeforeMinLength(t *testing.T) {
	rule := v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchRegex, Value: "ABCDE"}
	if _, err := identify.MatchProtocolRule([]byte("ABC"), rule); !errors.Is(err, identify.ErrIncompletePayload) {
		t.Fatalf("MatchProtocolRule() error = %v, want ErrIncompletePayload", err)
	}
	matched, err := identify.MatchProtocolRule([]byte("ABCXE"), rule)
	if err != nil {
		t.Fatalf("MatchProtocolRule() = %v", err)
	}
	if matched {
		t.Fatal("MatchProtocolRule() = true, want excluded once the minimum length arrived")
	}
}

// TestSniffProtocolHoldsForPendingRegex pins the sniffer-side consequence:
// with only a Regex rule loaded, non-matching traffic cannot be excluded
// early and runs until the source ends.
func TestSniffProtocolHoldsForPendingRegex(t *testing.T) {
	regexProtocol := protocol("default", "regex", "SENSOR", 100, 4096)
	regexProtocol.Spec.Rules[0] = v1alpha1.ProtocolRule{Kind: v1alpha1.ProtocolMatchRegex, Value: "SENSOR", Priority: ptrInt32(100)}
	repository := identify.NewStaticProtocolRepository(regexProtocol)

	result, err := identify.SniffProtocol(context.Background(), io.NopCloser(strings.NewReader("XYZ")), repository, "default")
	if err != nil {
		t.Fatalf("SniffProtocol() = %v", err)
	}
	if result.State != identify.SniffRejected {
		t.Fatalf("SniffProtocol() state = %s, want rejected", result.State)
	}
	if len(result.Buffer) != len("XYZ") {
		t.Fatalf("sniffed %d bytes, want the whole input held until the source ended", len(result.Buffer))
	}
}

// deadlineCapturingConn is a net.Conn whose Read fails immediately but whose
// SetReadDeadline calls remember the sniff timeout the library requested.
type deadlineCapturingConn struct {
	deadline    time.Time
	deadlineSet bool
}

func (conn *deadlineCapturingConn) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (conn *deadlineCapturingConn) Write(payload []byte) (int, error) {
	return len(payload), nil
}

func (conn *deadlineCapturingConn) Close() error {
	return nil
}

func (conn *deadlineCapturingConn) LocalAddr() net.Addr  { return nil }
func (conn *deadlineCapturingConn) RemoteAddr() net.Addr { return nil }

func (conn *deadlineCapturingConn) SetDeadline(t time.Time) error {
	return conn.SetReadDeadline(t)
}

func (conn *deadlineCapturingConn) SetReadDeadline(t time.Time) error {
	// The sniffer clears the deadline when it returns; keep the first value.
	if !conn.deadlineSet && !t.IsZero() {
		conn.deadline = t
		conn.deadlineSet = true
	}
	return nil
}

func (conn *deadlineCapturingConn) SetWriteDeadline(time.Time) error {
	return nil
}

func sniffTimeoutWindow(t *testing.T, protocols ...v1alpha1.Protocol) time.Duration {
	t.Helper()
	connection := &deadlineCapturingConn{}
	repository := identify.NewStaticProtocolRepository(protocols...)
	start := time.Now()
	result, err := identify.SniffProtocol(context.Background(), connection, repository, "default")
	if err != nil {
		t.Fatalf("SniffProtocol() = %v", err)
	}
	if result.State != identify.SniffRejected {
		t.Fatalf("SniffProtocol() state = %s, want rejected", result.State)
	}
	if !connection.deadlineSet {
		t.Fatal("sniffer did not set a read deadline")
	}
	return connection.deadline.Sub(start)
}

// TestSniffProtocolAggregatesTimeoutAcrossNamespace pins that the match
// timeout is the smallest explicitly configured value in the namespace.
func TestSniffProtocolAggregatesTimeoutAcrossNamespace(t *testing.T) {
	shorter := protocol("default", "shorter", "AB", 100, 4096)
	shorter.Spec.MatchTimeout = metav1Duration(150 * time.Millisecond)
	longer := protocol("default", "longer", "CD", 100, 4096)
	longer.Spec.MatchTimeout = metav1Duration(250 * time.Millisecond)

	if window := sniffTimeoutWindow(t, longer, shorter); window > 200*time.Millisecond {
		t.Fatalf("timeout window %s, want the smallest configured 150ms", window)
	}
}

// TestSniffProtocolUsesConfiguredTimeoutLongerThanDefault pins that explicit
// configuration is honored even when it exceeds the package default.
func TestSniffProtocolUsesConfiguredTimeoutLongerThanDefault(t *testing.T) {
	longer := protocol("default", "longer", "AB", 100, 4096)
	longer.Spec.MatchTimeout = metav1Duration(10 * time.Second)

	if window := sniffTimeoutWindow(t, longer); window < 8*time.Second {
		t.Fatalf("timeout window %s, want the configured 10s instead of the 5s default", window)
	}
}

// TestSniffProtocolDefaultsTimeoutWhenUnset pins that the timeout falls back
// to the package default when no Protocol in the namespace configures one.
func TestSniffProtocolDefaultsTimeoutWhenUnset(t *testing.T) {
	unset := protocol("default", "unset", "AB", 100, 4096)
	unset.Spec.MatchTimeout = nil

	if window := sniffTimeoutWindow(t, unset); window < 4*time.Second {
		t.Fatalf("timeout window %s, want the 5s default", window)
	}
}

// sniffBufferSizeResult returns the buffer the sniffer accumulated for a
// payload that never matches and exceeds every candidate buffer size, so the
// retained length reveals the aggregated buffer size. The never-matching
// Regex rule's minimum length (12000) exceeds the largest buffer under test,
// so the rule stays pending past the truncation point.
func sniffBufferSizeResult(t *testing.T, protocols ...v1alpha1.Protocol) []byte {
	t.Helper()
	neverPending := protocol("default", "never", strings.Repeat("a", 12000), 100, 4096)
	neverPending.Spec.Rules[0] = v1alpha1.ProtocolRule{
		Kind:     v1alpha1.ProtocolMatchRegex,
		Value:    strings.Repeat("a", 12000),
		Priority: ptrInt32(100),
	}
	all := append([]v1alpha1.Protocol{neverPending}, protocols...)
	repository := identify.NewStaticProtocolRepository(all...)
	payload := strings.Repeat("b", 9000)
	result, err := identify.SniffProtocol(context.Background(), io.NopCloser(strings.NewReader(payload)), repository, "default")
	if err != nil {
		t.Fatalf("SniffProtocol() = %v", err)
	}
	if result.State != identify.SniffRejected {
		t.Fatalf("SniffProtocol() state = %s, want rejected", result.State)
	}
	return result.Buffer
}

// TestSniffProtocolAggregatesBufferSizeAcrossNamespace pins that the sniff
// buffer is the largest explicitly configured size in the namespace.
func TestSniffProtocolAggregatesBufferSizeAcrossNamespace(t *testing.T) {
	small := protocol("default", "small", "AB", 100, 1024)
	large := protocol("default", "large", "CD", 100, 8192)

	if buffer := sniffBufferSizeResult(t, small, large); len(buffer) != 8192 {
		t.Fatalf("sniffed %d bytes, want the largest configured buffer 8192", len(buffer))
	}
}

// TestSniffProtocolDefaultsBufferSizeWhenUnset pins that the buffer falls
// back to the package default when no Protocol configures one.
func TestSniffProtocolDefaultsBufferSizeWhenUnset(t *testing.T) {
	unset := protocol("default", "unset", "AB", 100, 4096)
	unset.Spec.BufferSize = nil

	if buffer := sniffBufferSizeResult(t, unset); len(buffer) != 4096 {
		t.Fatalf("sniffed %d bytes, want the default buffer 4096", len(buffer))
	}
}
