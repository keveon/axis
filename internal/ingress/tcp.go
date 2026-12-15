package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/keveon/axis/internal/apis/v1alpha1"
)

// ErrProtocolRejected is returned when sniffed traffic has no Protocol match.
// The caller is responsible for rejection metrics, logs and dead-lettering.
var ErrProtocolRejected = errors.New("protocol lookup rejected traffic")

// ParserDialer creates a connection to the Protocol's parser Service.
type ParserDialer interface {
	DialParser(ctx context.Context, protocol *v1alpha1.Protocol) (net.Conn, error)
}

// RawTapStream receives raw ingress bytes.
type RawTapStream interface {
	io.Writer
	io.Closer
}

// RawTapBackend opens one raw tap delivery stream. Opening must not consume
// the ingress connection.
type RawTapBackend interface {
	Connect(ctx context.Context) (RawTapStream, error)
}

// TCPHandler sniffs one accepted TCP session, optionally mirrors the raw
// stream, then forwards buffered bytes and the remaining stream unchanged.
type TCPHandler struct {
	Repository ProtocolRepository
	Namespace  string
	Dialer     ParserDialer
	Tap        RawTapBackend
	TapPolicy  v1alpha1.FailurePolicy
	TapTimeout time.Duration
}

type tapReadCloser struct {
	source io.Reader
	stream RawTapStream
	policy v1alpha1.FailurePolicy
	limit  int
	buffer []byte
}

func (reader *tapReadCloser) setPrefix(prefix []byte) error {
	if reader == nil || len(prefix) == 0 {
		return nil
	}
	if err := reader.deliver(prefix); err != nil {
		return fmt.Errorf("deliver sniffed bytes to raw tap: %w", err)
	}
	return nil
}

func (reader *tapReadCloser) Read(payload []byte) (int, error) {
	readCount, err := reader.source.Read(payload)
	if readCount == 0 {
		return readCount, err
	}

	if writeErr := reader.deliver(payload[:readCount]); writeErr != nil {
		return readCount, writeErr
	}
	return readCount, err
}

func (reader *tapReadCloser) deliver(payload []byte) error {
	if len(reader.buffer) > 0 {
		if _, err := reader.stream.Write(reader.buffer); err != nil {
			return reader.bufferFailed(err, reader.buffer)
		}
		reader.buffer = reader.buffer[:0]
	}
	if _, err := reader.stream.Write(payload); err != nil {
		return reader.bufferFailed(err, payload)
	}
	return nil
}

func (reader *tapReadCloser) bufferFailed(writeErr error, payload []byte) error {
	if reader.policy != v1alpha1.FailurePolicyBuffer {
		return writeErr
	}
	for _, chunk := range [][]byte{reader.buffer, payload} {
		if len(reader.buffer)+len(chunk) > reader.limit {
			return fmt.Errorf("raw tap buffer limit exceeded: %w", writeErr)
		}
		reader.buffer = append(reader.buffer, chunk...)
	}
	return nil
}

func (reader *tapReadCloser) flushBuffer() error {
	if len(reader.buffer) == 0 {
		return nil
	}
	if _, err := reader.stream.Write(reader.buffer); err != nil {
		return fmt.Errorf("flush buffered raw tap: %w", err)
	}
	reader.buffer = reader.buffer[:0]
	return nil
}

func (reader *tapReadCloser) Close() error {
	err := reader.flushBuffer()
	if closeErr := reader.stream.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (handler *TCPHandler) handle(ctx context.Context, connection io.ReadCloser) error {
	if handler == nil {
		return fmt.Errorf("tcp handler is nil")
	}
	if connection == nil {
		return fmt.Errorf("tcp connection is nil")
	}
	if handler.Dialer == nil {
		return fmt.Errorf("parser dialer is nil")
	}
	if handler.Tap != nil && handler.TapPolicy == "" {
		handler.TapPolicy = v1alpha1.FailurePolicyIgnore
	}

	tapReader, tapCleanup, tapErr := handler.openTap(ctx, connection)
	if tapErr != nil {
		return tapErr
	}
	defer tapCleanup()

	namespace := handler.Namespace
	if namespace == "" {
		namespace = "default"
	}
	result, err := SniffProtocol(ctx, connection, handler.Repository, namespace)
	if err != nil {
		return err
	}
	if result.State != SniffMatched || result.Protocol == nil {
		return ErrProtocolRejected
	}
	if err := tapReader.setPrefix(result.Buffer); err != nil {
		return err
	}

	destination, err := handler.Dialer.DialParser(ctx, result.Protocol)
	if err != nil {
		return fmt.Errorf("dial parser %s/%s: %w", result.Protocol.Namespace, result.Protocol.Name, err)
	}
	defer destination.Close()

	if _, err := destination.Write(result.Buffer); err != nil {
		return fmt.Errorf("write sniffed bytes: %w", err)
	}

	relaySource := io.Reader(connection)
	if tapReader != nil {
		relaySource = tapReader
	}
	if _, err := io.Copy(destination, relaySource); err != nil {
		return fmt.Errorf("relay remaining stream: %w", err)
	}
	return nil
}

// HandleTCPReader allows transport adapters to reuse TCP dispatch semantics on
// any byte stream. Deadline enforcement is delegated to the adapter context.
func (handler *TCPHandler) HandleTCPReader(ctx context.Context, connection io.ReadCloser) error {
	return handler.handle(ctx, connection)
}

// HandleTCP performs lookup and dispatch. It returns ErrProtocolRejected when
// no Protocol matches or the match timeout expires.
func (handler *TCPHandler) HandleTCP(ctx context.Context, connection net.Conn) error {
	return handler.handle(ctx, connection)
}

func (handler *TCPHandler) openTap(ctx context.Context, source io.Reader) (*tapReadCloser, func(), error) {
	if handler.Tap == nil {
		return nil, func() {}, nil
	}

	timeout := handler.TapTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	connectCtx, cancel := context.WithTimeout(ctx, timeout)
	stream, err := handler.Tap.Connect(connectCtx)
	cancel()
	if err != nil {
		if handler.TapPolicy == v1alpha1.FailurePolicyIgnore {
			return nil, func() {}, nil
		}
		if handler.TapPolicy == v1alpha1.FailurePolicyFail {
			return nil, func() {}, fmt.Errorf("connect fail-closed raw tap: %w", err)
		}
		return nil, func() {}, fmt.Errorf("connect raw tap with %s policy: %w", handler.TapPolicy, err)
	}

	if connection, canSetDeadline := stream.(interface{ SetWriteDeadline(time.Time) error }); canSetDeadline {
		if err := connection.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			_ = stream.Close()
			return nil, func() {}, fmt.Errorf("set raw tap write deadline: %w", err)
		}
	}

	tapReader := &tapReadCloser{
		source: source,
		stream: stream,
		policy: handler.TapPolicy,
		limit:  1024 * 1024,
	}
	return tapReader, func() {
		if err := tapReader.Close(); err != nil && handler.TapPolicy == v1alpha1.FailurePolicyFail {
			_ = err
		}
	}, nil
}
