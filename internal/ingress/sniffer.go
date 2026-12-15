package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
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

// SniffResult carries the selected Protocol and the exact buffered prefix.
type SniffResult struct {
	State    SniffState
	Buffer   []byte
	Protocol *v1alpha1.Protocol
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

	timeout := sniffTimeout(protocols)
	bufferSize := sniffBufferSize(protocols)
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
			result, lookupErr := LookupProtocol(ctx, repository, namespace, buffer)
			if lookupErr != nil {
				return nil, lookupErr
			}
			if result != nil {
				return &SniffResult{State: SniffMatched, Buffer: buffer, Protocol: result.Protocol}, nil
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

func sniffTimeout(protocols []v1alpha1.Protocol) time.Duration {
	timeout := defaultMatchTimeout
	for index := range protocols {
		configured := MatchTimeout(&protocols[index])
		if configured < timeout {
			timeout = configured
		}
	}
	return timeout
}

func sniffBufferSize(protocols []v1alpha1.Protocol) int {
	bufferSize := defaultBufferSize
	for index := range protocols {
		configured := int32(defaultBufferSize)
		if protocols[index].Spec.BufferSize != nil {
			configured = *protocols[index].Spec.BufferSize
		}
		if configured > int32(bufferSize) {
			bufferSize = int(configured)
		}
	}
	return bufferSize
}
