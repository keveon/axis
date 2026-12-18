package ingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// ErrProtocolRejected is returned when sniffed traffic has no Protocol match.
// The caller is responsible for rejection metrics, logs and dead-lettering.
var ErrProtocolRejected = errors.New("protocol lookup rejected traffic")

// ParserDialer creates a connection to the Protocol's core process.
type ParserDialer interface {
	DialParser(ctx context.Context, protocol *v1alpha1.Protocol) (net.Conn, error)
}

// TCPHandler sniffs one accepted TCP session and forwards the buffered bytes
// and the remaining stream unchanged to the matching Protocol.
//
// Raw taps are not supported. The feature is being rebuilt on the Dispatcher.
type TCPHandler struct {
	Repository identify.ProtocolRepository
	Namespace  string
	Dialer     ParserDialer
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

	namespace := handler.Namespace
	if namespace == "" {
		namespace = "default"
	}
	result, err := identify.SniffProtocol(ctx, connection, handler.Repository, namespace)
	if err != nil {
		return err
	}
	if result.State != identify.SniffMatched || result.Protocol == nil {
		return ErrProtocolRejected
	}

	destination, err := handler.Dialer.DialParser(ctx, result.Protocol)
	if err != nil {
		return fmt.Errorf("dial protocol core %s/%s: %w", result.Protocol.Namespace, result.Protocol.Name, err)
	}
	defer destination.Close()

	if _, err := destination.Write(result.Buffer); err != nil {
		return fmt.Errorf("write sniffed bytes: %w", err)
	}
	if _, err := io.Copy(destination, connection); err != nil {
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
