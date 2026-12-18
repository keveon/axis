package identify

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
)

const defaultBufferSize = 4096

// SniffState distinguishes matched traffic from traffic that cannot safely be
// forwarded to a parser.
type SniffState string

const (
	// SniffMatched means buffered bytes are available and the stream is ready
	// for dispatch to the selected parser.
	SniffMatched SniffState = "Matched"
	// SniffRejected means the deadline expired before any Protocol matched.
	SniffRejected SniffState = "Rejected"
)

// compiledProtocol is a Protocol with rules decoded once per sniff session.
type compiledProtocol struct {
	protocol *v1alpha1.Protocol
	rules    []compiledRule
}

// SniffResult carries the selected Protocol, matched Rule and buffered prefix.
type SniffResult struct {
	State    SniffState
	Buffer   []byte
	Protocol *v1alpha1.Protocol
	Rule     *v1alpha1.ProtocolRule
}

// SniffProtocol reads at most bufferSize bytes until lookup succeeds. The
// caller must forward Result.Buffer before the remaining source stream.
func SniffProtocol(
	ctx context.Context,
	source io.Reader,
	repository ProtocolRepository,
	namespace string,
) (*SniffResult, error) {
	if source == nil {
		return nil, fmt.Errorf("sniff source is nil")
	}
	if repository == nil {
		return nil, fmt.Errorf("protocol repository is nil")
	}

	protocols, err := repository.ProtocolsForLookup(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("list protocols for lookup: %w", err)
	}

	var scoped []compiledProtocol
	for index := range protocols {
		if protocols[index].Namespace != namespace {
			continue
		}
		compiledRules, err := CompileProtocolRules(&protocols[index])
		if err != nil {
			return nil, err
		}
		scoped = append(scoped, compiledProtocol{protocol: &protocols[index], rules: compiledRules})
	}
	if len(scoped) == 0 {
		return &SniffResult{State: SniffRejected}, nil
	}

	timeout := sniffTimeout(scoped)
	bufferSize := sniffBufferSize(scoped)
	buffer := make([]byte, 0, bufferSize)
	chunk := make([]byte, 1)
	if connection, canSetDeadline := source.(net.Conn); canSetDeadline {
		if err := connection.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			return nil, fmt.Errorf("set sniff read deadline: %w", err)
		}
	}
	defer func() {
		if connection, canSetDeadline := source.(net.Conn); canSetDeadline {
			_ = connection.SetReadDeadline(time.Time{})
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("protocol sniff canceled: %w", err)
		}

		readCount, readErr := source.Read(chunk)
		if readCount > 0 {
			readLimit := bufferSize - len(buffer)
			if readLimit > readCount {
				readLimit = readCount
			}
			if readLimit > 0 {
				buffer = append(buffer, chunk[:readLimit]...)
			}

			matched, allExcluded, matchErr := matchCompiledProtocols(scoped, buffer)
			if matchErr != nil {
				return nil, matchErr
			}
			if matched != nil {
				return &SniffResult{State: SniffMatched, Buffer: buffer, Protocol: matched.Protocol, Rule: matched.Rule}, nil
			}
			if allExcluded {
				return &SniffResult{State: SniffRejected, Buffer: buffer}, nil
			}
			if len(buffer) > bufferSize {
				return nil, fmt.Errorf("sniff buffer overflow: %d bytes", len(buffer))
			}
		}

		if readErr == nil {
			continue
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, os.ErrDeadlineExceeded) {
			return &SniffResult{State: SniffRejected, Buffer: buffer}, nil
		}
		if readErr != nil {
			return nil, fmt.Errorf("read sniff payload: %w", readErr)
		}
		return &SniffResult{State: SniffRejected, Buffer: buffer}, nil
	}
}

// matchCompiledProtocols classifies every rule of every Protocol against the
// buffered payload. The match unit is the rule: all rules of all Protocols
// stay candidates, ranked by rule priority, then Protocol namespace and name,
// then the order rules are declared in. A pending rule defers the decision
// even when rules already match, and the second return value reports whether
// every rule has been definitively excluded so the caller can reject without
// waiting for more bytes.
func matchCompiledProtocols(protocols []compiledProtocol, payload []byte) (*ProtocolResult, bool, error) {
	type candidate struct {
		result   ProtocolResult
		priority int32
	}
	var matches []candidate
	pending := 0
	excluded := 0
	total := 0
	for protocolIndex := range protocols {
		compiled := &protocols[protocolIndex]
		for ruleIndex := range compiled.rules {
			total++
			precompiled := &compiled.rules[ruleIndex]
			matched, err := matchCompiledRule(payload, precompiled)
			if errors.Is(err, ErrIncompletePayload) {
				pending++
				continue
			}
			if err != nil {
				return nil, false, fmt.Errorf("match protocol %s/%s: %w", compiled.protocol.Namespace, compiled.protocol.Name, err)
			}
			if !matched {
				excluded++
				continue
			}
			matches = append(matches, candidate{
				result:   ProtocolResult{Protocol: compiled.protocol, Rule: &precompiled.rule},
				priority: rulePriority(precompiled.rule),
			})
		}
	}
	if len(matches) > 0 && pending > 0 {
		return nil, false, nil
	}
	if len(matches) == 0 {
		return nil, pending == 0 && excluded == total, nil
	}

	sort.SliceStable(matches, func(left, right int) bool {
		if matches[left].priority != matches[right].priority {
			return matches[left].priority < matches[right].priority
		}
		leftProtocol := matches[left].result.Protocol
		rightProtocol := matches[right].result.Protocol
		if leftProtocol.Namespace != rightProtocol.Namespace {
			return leftProtocol.Namespace < rightProtocol.Namespace
		}
		return leftProtocol.Name < rightProtocol.Name
	})
	winner := matches[0].result
	return &winner, false, nil
}

func matchCompiledRule(payload []byte, compiled *compiledRule) (bool, error) {
	rule := &compiled.rule
	if len(payload) < compiled.minLen && !compiled.canStillMatch(payload) {
		return false, nil
	}
	if len(payload) < compiled.minLen {
		return false, ErrIncompletePayload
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
			return bytes.HasPrefix(bytes.ToLower(payload[:min(len(compiled.value), len(payload))]), bytes.ToLower(compiled.value)) && len(payload) >= len(compiled.value), nil
		}
		return bytes.HasPrefix(payload, compiled.value), nil
	case v1alpha1.ProtocolMatchMagic:
		offset := int32(0)
		if rule.Offset != nil {
			offset = *rule.Offset
		}
		if offset > int32(len(payload)) {
			return false, nil
		}
		return bytes.HasPrefix(payload[offset:], compiled.value), nil
	case v1alpha1.ProtocolMatchRegex:
		return compiled.regex.Match(payload), nil
	default:
		return false, fmt.Errorf("unknown protocol match kind %q", rule.Kind)
	}
}

// sniffTimeout returns the smallest match timeout explicitly configured in the
// namespace. When no Protocol configures one, it falls back to the package
// default.
func sniffTimeout(protocols []compiledProtocol) time.Duration {
	timeout := time.Duration(0)
	for index := range protocols {
		configured := protocols[index].protocol.Spec.MatchTimeout
		if configured == nil || configured.Duration <= 0 {
			continue
		}
		if timeout == 0 || configured.Duration < timeout {
			timeout = configured.Duration
		}
	}
	if timeout == 0 {
		return defaultMatchTimeout
	}
	return timeout
}

// BufferSize returns the Protocol's configured buffer size or the package
// default.
func BufferSize(protocol *v1alpha1.Protocol) int {
	if protocol == nil || protocol.Spec.BufferSize == nil || *protocol.Spec.BufferSize <= 0 {
		return defaultBufferSize
	}
	return int(*protocol.Spec.BufferSize)
}

// sniffBufferSize returns the largest buffer size explicitly configured in the
// namespace. When no Protocol configures one, it falls back to the package
// default.
func sniffBufferSize(protocols []compiledProtocol) int {
	bufferSize := 0
	for index := range protocols {
		configured := protocols[index].protocol.Spec.BufferSize
		if configured == nil || *configured <= 0 {
			continue
		}
		if size := int(*configured); size > bufferSize {
			bufferSize = size
		}
	}
	if bufferSize == 0 {
		return defaultBufferSize
	}
	return bufferSize
}
