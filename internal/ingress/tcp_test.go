package ingress_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
	"github.com/keveon/axis/internal/ingress"
)

// protocol builds a Protocol with one Prefix rule for handler tests. The
// identification rules themselves live in internal/identify.
func protocol(namespace string, name string, value string, priority int32, bufferSize int32) v1alpha1.Protocol {
	timeout := &metav1.Duration{Duration: 150 * time.Millisecond}
	return v1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: v1alpha1.ProtocolSpec{
			Header: []v1alpha1.HeaderField{
				{Name: "startMark", Offset: 0, Length: int32(len(value)), Encoding: v1alpha1.HeaderFieldEncodingASCII},
			},
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: value, Priority: &priority},
			},
			BufferSize:   &bufferSize,
			MatchTimeout: timeout,
			Image:        "registry.internal.example.com/axis/protocol-core:1.0.0",
		},
	}
}

type recordingDialer struct {
	connection net.Conn
	err        error
}

func (dialer *recordingDialer) DialParser(context.Context, *v1alpha1.Protocol) (net.Conn, error) {
	return dialer.connection, dialer.err
}

func TestTCPHandlerPreservesSniffedBytesAndOrder(t *testing.T) {
	var parserSink concurrentBuffer
	request := strings.NewReader("SENSORBODY")
	ingressConnection := readWriteNopCloser{Reader: request, Writer: io.Discard}

	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{connection: testNetConn{Writer: &parserSink}},
	}
	if err := handler.HandleTCPReader(context.Background(), ingressConnection); err != nil {
		t.Fatalf("HandleTCPReader() = %v", err)
	}
	if request.Len() != 0 {
		t.Fatalf("ingress source retained %d bytes", request.Len())
	}
	if parserSink.String() != "SENSORBODY" {
		t.Fatalf("parser payload = %q, want %q", parserSink.String(), "SENSORBODY")
	}
}

func TestTCPHandlerRejectsSniffTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen sniff timeout server = %v", err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr == nil {
			accepted <- connection
		}
	}()
	client, err := net.Dial(listener.Addr().Network(), listener.Addr().String())
	if err != nil {
		t.Fatalf("dial sniff timeout server = %v", err)
	}
	defer client.Close()
	ingressConnection := <-accepted
	defer ingressConnection.Close()

	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{},
	}
	done := make(chan error, 1)
	go func() {
		done <- handler.HandleTCP(context.Background(), ingressConnection)
	}()

	select {
	case err := <-done:
		if err != ingress.ErrProtocolRejected {
			t.Fatalf("HandleTCP() = %v, want %v", err, ingress.ErrProtocolRejected)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("sniff timeout did not complete")
	}
}

type readWriteNopCloser struct {
	io.Reader
	io.Writer
}

func (connection readWriteNopCloser) Close() error {
	return nil
}

type testNetConn struct {
	io.Reader
	io.Writer
}

type concurrentBuffer struct {
	mu    sync.Mutex
	inner bytes.Buffer
}

func (buffer *concurrentBuffer) Write(payload []byte) (int, error) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return buffer.inner.Write(payload)
}

func (buffer *concurrentBuffer) String() string {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return buffer.inner.String()
}

func (connection testNetConn) Read(payload []byte) (int, error) {
	return connection.Reader.Read(payload)
}

func (connection testNetConn) Write(payload []byte) (int, error) {
	return connection.Writer.Write(payload)
}

func (connection testNetConn) Close() error {
	return nil
}

func (connection testNetConn) LocalAddr() net.Addr {
	return nil
}

func (connection testNetConn) RemoteAddr() net.Addr {
	return nil
}

func (connection testNetConn) SetDeadline(time.Time) error {
	return nil
}

func (connection testNetConn) SetReadDeadline(time.Time) error {
	return nil
}

func (connection testNetConn) SetWriteDeadline(time.Time) error {
	return nil
}
