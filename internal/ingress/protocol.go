package ingress

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/keveon/axis/internal/apis/v1alpha1"
)

const defaultMatchTimeout = 5 * time.Second

// ProtocolResult identifies the Protocol and Rule selected by payload
// inspection.
type ProtocolResult struct {
	Protocol *v1alpha1.Protocol
	Rule     *v1alpha1.ProtocolRule
}

// ErrIncompletePayload reports that the buffered prefix cannot yet satisfy the
// rule, but more bytes may still match. Sniffers must continue reading.
var ErrIncompletePayload = errors.New("protocol rule needs more payload bytes")

// compiledRule carries a rule with its immutable matching artifacts. It is
// built once per Protocol and reused for every connection.
type compiledRule struct {
	rule   v1alpha1.ProtocolRule
	value  []byte
	regex  *regexp.Regexp
	minLen int
}

// CompileProtocolRules validates and precompiles all rules of a Protocol.
// Configuration errors surface here instead of on the data path.
func CompileProtocolRules(protocol *v1alpha1.Protocol) ([]compiledRule, error) {
	compiled := make([]compiledRule, 0, len(protocol.Spec.Rules))
	for index := range protocol.Spec.Rules {
		rule := protocol.Spec.Rules[index]
		value, err := decodeRuleValue(rule)
		if err != nil {
			return nil, fmt.Errorf("protocol %s/%s rule %d: %w", protocol.Namespace, protocol.Name, index, err)
		}
		compiledRule := compiledRule{rule: rule, value: value}
		switch rule.Kind {
		case v1alpha1.ProtocolMatchPrefix:
			compiledRule.minLen = len(value)
		case v1alpha1.ProtocolMatchMagic:
			compiledRule.minLen = len(value)
			if rule.Offset != nil {
				compiledRule.minLen += int(*rule.Offset)
			}
		}
		if rule.Kind == v1alpha1.ProtocolMatchRegex {
			expression := string(value)
			if rule.CaseInsensitive != nil && *rule.CaseInsensitive {
				expression = "(?i)" + expression
			}
			regex, err := regexp.Compile(expression)
			if err != nil {
				return nil, fmt.Errorf("protocol %s/%s rule %d: compile regex: %w", protocol.Namespace, protocol.Name, index, err)
			}
			compiledRule.regex = regex
			compiledRule.minLen = regexMinLen(expression)
		}
		// A requireBinary qualifier is only decidable once its whole compare
		// window has arrived, so the rule stays pending until the largest
		// offset+length across qualifiers is buffered.
		for qualifierIndex := range rule.RequireBinary {
			_, length, err := decodeQualifier(rule.RequireBinary[qualifierIndex])
			if err != nil {
				return nil, fmt.Errorf("protocol %s/%s rule %d: binary qualifier %d: %w", protocol.Namespace, protocol.Name, index, qualifierIndex, err)
			}
			if required := int(rule.RequireBinary[qualifierIndex].Offset) + length; required > compiledRule.minLen {
				compiledRule.minLen = required
			}
		}
		compiled = append(compiled, compiledRule)
	}
	return compiled, nil
}

// canStillMatch reports whether the buffered prefix is still consistent with
// the rule. It lets the sniffer reject early when a partial payload already
// contradicts the rule instead of waiting for more bytes.
func (compiled *compiledRule) canStillMatch(payload []byte) bool {
	rule := &compiled.rule
	switch rule.Kind {
	case v1alpha1.ProtocolMatchPrefix:
		if rule.CaseInsensitive != nil && *rule.CaseInsensitive {
			return bytes.EqualFold(payload, compiled.value[:min(len(payload), len(compiled.value))])
		}
		return bytes.HasPrefix(payload, compiled.value[:min(len(payload), len(compiled.value))])
	case v1alpha1.ProtocolMatchMagic:
		offset := 0
		if rule.Offset != nil {
			offset = int(*rule.Offset)
		}
		if len(payload) <= offset {
			return true
		}
		available := min(len(payload)-offset, len(compiled.value))
		return bytes.HasPrefix(payload[offset:offset+available], compiled.value[:available])
	case v1alpha1.ProtocolMatchRegex:
		return true
	default:
		return true
	}
}

// regexMinLen returns the fewest bytes a payload must contain before the
// expression can possibly match.
func regexMinLen(expression string) int {
	parsed, err := syntax.Parse(expression, syntax.Perl)
	if err != nil {
		return 0
	}
	return regexTreeMinLen(parsed)
}

func regexTreeMinLen(node *syntax.Regexp) int {
	switch node.Op {
	case syntax.OpLiteral:
		return len(string(node.Rune))
	case syntax.OpCapture, syntax.OpPlus:
		return regexTreeMinLen(node.Sub[0])
	case syntax.OpRepeat:
		if node.Min == 0 {
			return 0
		}
		return node.Min * regexTreeMinLen(node.Sub[0])
	case syntax.OpConcat:
		total := 0
		for _, sub := range node.Sub {
			total += regexTreeMinLen(sub)
		}
		return total
	case syntax.OpAlternate:
		best := -1
		for _, sub := range node.Sub {
			length := regexTreeMinLen(sub)
			if best < 0 || length < best {
				best = length
			}
		}
		return best
	default:
		return 0
	}
}

// ProtocolRepository supplies the Protocols considered during one lookup.
type ProtocolRepository interface {
	ProtocolsForLookup(ctx context.Context, namespace string) ([]v1alpha1.Protocol, error)
}

type staticProtocolRepository struct {
	protocols []v1alpha1.Protocol
}

func (repository *staticProtocolRepository) ProtocolsForLookup(
	context.Context,
	string,
) ([]v1alpha1.Protocol, error) {
	return repository.protocols, nil
}

// NewStaticProtocolRepository adapts an in-memory Protocol list to the lookup
// repository. Callers must not mutate the protocols after passing them here.
func NewStaticProtocolRepository(protocols ...v1alpha1.Protocol) ProtocolRepository {
	return &staticProtocolRepository{protocols: protocols}
}

// LookupProtocol decodes and evaluates Protocol rules in priority order.
func LookupProtocol(
	ctx context.Context,
	repository ProtocolRepository,
	namespace string,
	payload []byte,
) (*ProtocolResult, error) {
	if repository == nil {
		return nil, fmt.Errorf("protocol repository is nil")
	}

	protocols, err := repository.ProtocolsForLookup(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("list protocols for lookup: %w", err)
	}

	type candidate struct {
		result        ProtocolResult
		priority      int32
		protocolIndex int
	}
	matches := make([]candidate, 0)
	for protocolIndex := range protocols {
		protocol := &protocols[protocolIndex]
		if protocol.Namespace != namespace {
			continue
		}
		for _, rule := range protocol.Spec.Rules {
			matched, matchErr := MatchProtocolRule(payload, rule)
			if errors.Is(matchErr, ErrIncompletePayload) {
				continue
			}
			if matchErr != nil {
				return nil, fmt.Errorf("match protocol %s/%s: %w", protocol.Namespace, protocol.Name, matchErr)
			}
			if !matched {
				continue
			}
			matches = append(matches, candidate{
				result:        ProtocolResult{Protocol: protocol, Rule: &rule},
				priority:      rulePriority(rule),
				protocolIndex: protocolIndex,
			})
			break
		}
	}
	if len(matches) == 0 {
		return nil, nil
	}

	sort.SliceStable(matches, func(left, right int) bool {
		if matches[left].priority != matches[right].priority {
			return matches[left].priority < matches[right].priority
		}
		return matches[left].protocolIndex < matches[right].protocolIndex
	})
	result := matches[0].result
	return &result, nil
}

// MatchProtocolRule reports whether a sniffed payload satisfies one rule.
func MatchProtocolRule(payload []byte, rule v1alpha1.ProtocolRule) (bool, error) {
	compiled, err := CompileProtocolRules(&v1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: "adhoc"},
		Spec:       v1alpha1.ProtocolSpec{Rules: []v1alpha1.ProtocolRule{rule}},
	})
	if err != nil {
		return false, err
	}
	return matchCompiledRule(payload, &compiled[0])
}

// decodeQualifier decodes a binary qualifier and returns the expected bytes
// plus how many of them the rule compares. Configuration errors surface here
// so they never reach the data path.
func decodeQualifier(qualifier v1alpha1.BinaryRuleQualifier) ([]byte, int, error) {
	decoded, err := base64.StdEncoding.DecodeString(qualifier.Value)
	if err != nil {
		return nil, 0, fmt.Errorf("decode value: %w", err)
	}
	length := int32(len(decoded))
	if qualifier.Length != nil {
		length = *qualifier.Length
	}
	if length <= 0 {
		return nil, 0, fmt.Errorf("length must be positive")
	}
	if length > int32(len(decoded)) {
		return nil, 0, fmt.Errorf("length %d exceeds decoded value length %d", length, len(decoded))
	}
	return decoded, int(length), nil
}

// matchBinaryQualifier reports whether the buffered prefix satisfies one
// requireBinary qualifier. When the compare window has not arrived yet it
// returns ErrIncompletePayload: the rule stays pending instead of being
// excluded. Bytes that have arrived and differ still mean no match.
func matchBinaryQualifier(payload []byte, qualifier v1alpha1.BinaryRuleQualifier) (bool, error) {
	decoded, length, err := decodeQualifier(qualifier)
	if err != nil {
		return false, err
	}
	offset := int(qualifier.Offset)
	if offset+length > len(payload) {
		return false, ErrIncompletePayload
	}
	return bytes.Equal(payload[offset:offset+length], decoded[:length]), nil
}

func decodeRuleValue(rule v1alpha1.ProtocolRule) ([]byte, error) {
	encoding := rule.Encoding
	if encoding == "" {
		encoding = v1alpha1.PayloadEncodingText
	}

	switch encoding {
	case v1alpha1.PayloadEncodingText:
		return []byte(rule.Value), nil
	case v1alpha1.PayloadEncodingBase64:
		decoded, err := base64.StdEncoding.DecodeString(rule.Value)
		if err != nil {
			return nil, fmt.Errorf("decode base64 value: %w", err)
		}
		return decoded, nil
	default:
		return nil, fmt.Errorf("unknown payload encoding %q", encoding)
	}
}

func rulePriority(rule v1alpha1.ProtocolRule) int32 {
	if rule.Priority == nil {
		return 100
	}
	return *rule.Priority
}

// MatchTimeout returns the configured timeout or the safe package default.
func MatchTimeout(protocol *v1alpha1.Protocol) time.Duration {
	if protocol == nil || protocol.Spec.MatchTimeout == nil || protocol.Spec.MatchTimeout.Duration <= 0 {
		return defaultMatchTimeout
	}
	return protocol.Spec.MatchTimeout.Duration
}
