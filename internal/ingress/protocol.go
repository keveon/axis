package ingress

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"regexp"
	"sort"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
)

const defaultMatchTimeout = 5 * time.Second

// ProtocolResult identifies the Protocol selected by payload inspection.
type ProtocolResult struct {
	Protocol *v1alpha1.Protocol
	Rule     v1alpha1.ProtocolRule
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
		result      ProtocolResult
		priority    int32
		protocolDex int
	}
	matches := make([]candidate, 0)
	for protocolIndex := range protocols {
		protocol := &protocols[protocolIndex]
		if protocol.Namespace != namespace {
			continue
		}
		for _, rule := range protocol.Spec.Rules {
			matched, matchErr := MatchProtocolRule(payload, rule)
			if matchErr != nil {
				return nil, fmt.Errorf("match protocol %s/%s: %w", protocol.Namespace, protocol.Name, matchErr)
			}
			if !matched {
				continue
			}
			matches = append(matches, candidate{
				result:      ProtocolResult{Protocol: protocol, Rule: rule},
				priority:    rulePriority(rule),
				protocolDex: protocolIndex,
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
		return matches[left].protocolDex < matches[right].protocolDex
	})
	result := matches[0].result
	return &result, nil
}

// MatchProtocolRule reports whether a sniffed payload satisfies one rule.
func MatchProtocolRule(payload []byte, rule v1alpha1.ProtocolRule) (bool, error) {
	expected, err := decodeRuleValue(rule)
	if err != nil {
		return false, err
	}
	for index := range rule.RequireBinary {
		matched, err := matchBinaryQualifier(payload, rule.RequireBinary[index])
		if err != nil {
			return false, fmt.Errorf("binary qualifier %d: %w", index, err)
		}
		if !matched {
			return false, nil
		}
	}

	switch rule.Kind {
	case v1alpha1.ProtocolMatchPrefix:
		if rule.CaseInsensitive != nil && *rule.CaseInsensitive {
			return bytes.EqualFold(payload[:min(len(expected), len(payload))], expected[:min(len(expected), len(payload))]) && len(payload) >= len(expected), nil
		}
		return bytes.HasPrefix(payload, expected), nil
	case v1alpha1.ProtocolMatchMagic:
		offset := int32(0)
		if rule.Offset != nil {
			offset = *rule.Offset
		}
		if offset > int32(len(payload)) {
			return false, nil
		}
		return bytes.HasPrefix(payload[offset:], expected), nil
	case v1alpha1.ProtocolMatchRegex:
		expression := string(expected)
		if rule.CaseInsensitive != nil && *rule.CaseInsensitive {
			expression = "(?i)" + expression
		}
		compiled, err := regexp.Compile(expression)
		if err != nil {
			return false, fmt.Errorf("compile regex: %w", err)
		}
		return compiled.Match(payload), nil
	default:
		return false, fmt.Errorf("unknown protocol match kind %q", rule.Kind)
	}
}

func matchBinaryQualifier(payload []byte, qualifier v1alpha1.BinaryRuleQualifier) (bool, error) {
	decoded, err := base64.StdEncoding.DecodeString(qualifier.Value)
	if err != nil {
		return false, fmt.Errorf("decode value: %w", err)
	}
	length := int32(len(decoded))
	if qualifier.Length != nil {
		length = *qualifier.Length
	}
	if length <= 0 {
		return false, fmt.Errorf("length must be positive")
	}
	if length > int32(len(decoded)) {
		return false, fmt.Errorf("length %d exceeds decoded value length %d", length, len(decoded))
	}
	offset := int(qualifier.Offset)
	if offset > len(payload) {
		return false, nil
	}
	return len(payload[offset:]) >= int(length) && bytes.Equal(payload[offset:offset+int(length)], decoded[:length]), nil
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
