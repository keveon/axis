package ingress_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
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
			Rules: []v1alpha1.ProtocolRule{
				{Kind: v1alpha1.ProtocolMatchPrefix, Value: value, Priority: &priority},
			},
			BufferSize:   &bufferSize,
			MatchTimeout: timeout,
			Parser: v1alpha1.ParserReference{
				Name: name + "-parser",
				Port: 9000,
			},
		},
	}
}

func assertError(message string) error {
	return assertErrorType{message: message}
}

type assertErrorType struct {
	message string
}

func (err assertErrorType) Error() string {
	return err.message
}

type recordingDialer struct {
	connection net.Conn
	err        error
}

func (dialer *recordingDialer) DialParser(context.Context, *v1alpha1.Protocol) (net.Conn, error) {
	return dialer.connection, dialer.err
}

type pipeTap struct {
	connection net.Conn
	err        error
}

func (tap *pipeTap) Connect(context.Context) (ingress.RawTapStream, error) {
	return tap.connection, tap.err
}

func TestTCPHandlerPreservesSniffedBytesAndOrder(t *testing.T) {
	var parserSink concurrentBuffer
	var tapSink concurrentBuffer
	request := strings.NewReader("SENSORBODY")
	ingressConnection := readWriteNopCloser{Reader: request, Writer: io.Discard}

	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{connection: testNetConn{Writer: &parserSink}},
		Tap:        &pipeTap{connection: testNetConn{Writer: &tapSink}},
		TapPolicy:  v1alpha1.FailurePolicyBuffer,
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
	if tapSink.String() != "SENSORBODY" {
		t.Fatalf("tap payload = %q, want %q", tapSink.String(), "SENSORBODY")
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

func TestTCPHandlerIgnoresTapFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ingress server = %v", err)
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
		t.Fatalf("dial ingress server = %v", err)
	}
	defer client.Close()
	ingressConnection := <-accepted
	defer ingressConnection.Close()

	var parserSink concurrentBuffer

	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{connection: testNetConn{Writer: &parserSink}},
		Tap:        &pipeTap{err: assertError("tap connect failed")},
		TapPolicy:  v1alpha1.FailurePolicyIgnore,
	}
	go func() {
		_ = handler.HandleTCP(context.Background(), ingressConnection)
	}()
	if _, err := client.Write([]byte("SENSORBODY")); err != nil {
		t.Fatalf("write request = %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("close request = %v", err)
	}

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && parserSink.String() != "SENSORBODY" {
		time.Sleep(5 * time.Millisecond)
	}
	if got := parserSink.String(); got != "SENSORBODY" {
		t.Fatalf("parser payload = %q, want %q", got, "SENSORBODY")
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

type closableTapStream struct {
	io.Writer
	closed *atomic.Bool
}

func (stream *closableTapStream) Close() error {
	stream.closed.Store(true)
	return nil
}

type singleTap struct {
	stream ingress.RawTapStream
}

func (tap *singleTap) Connect(context.Context) (ingress.RawTapStream, error) {
	return tap.stream, nil
}

func TestTCPHandlerClosesTapOnDialFailure(t *testing.T) {
	closed := &atomic.Bool{}
	tap := &singleTap{stream: &closableTapStream{Writer: io.Discard, closed: closed}}
	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{err: assertError("dial failed")},
		Tap:        tap,
		TapPolicy:  v1alpha1.FailurePolicyIgnore,
	}
	if err := handler.HandleTCPReader(context.Background(), io.NopCloser(strings.NewReader("SENSORBODY"))); err == nil {
		t.Fatal("HandleTCPReader() = nil, want dial error")
	}
	if !closed.Load() {
		t.Fatal("tap stream was not closed after dial failure")
	}
}

func TestTCPHandlerIgnorePolicyKeepsRelayWhenTapWriteFails(t *testing.T) {
	var parserSink concurrentBuffer
	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{connection: testNetConn{Writer: &parserSink}},
		Tap:        &singleTap{stream: &closableTapStream{Writer: failingWriter{}, closed: &atomic.Bool{}}},
		TapPolicy:  v1alpha1.FailurePolicyIgnore,
	}
	if err := handler.HandleTCPReader(context.Background(), io.NopCloser(strings.NewReader("SENSORBODY"))); err != nil {
		t.Fatalf("HandleTCPReader() = %v, want nil", err)
	}
	if got := parserSink.String(); got != "SENSORBODY" {
		t.Fatalf("parser payload = %q, want %q", got, "SENSORBODY")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, assertError("tap down")
}

func TestTCPHandlerFailPolicyAbortsWhenTapWriteFails(t *testing.T) {
	var parserSink concurrentBuffer
	handler := &ingress.TCPHandler{
		Repository: identify.NewStaticProtocolRepository(protocol("default", "sensor", "SENSOR", 1, 4096)),
		Namespace:  "default",
		Dialer:     &recordingDialer{connection: testNetConn{Writer: &parserSink}},
		Tap:        &singleTap{stream: &closableTapStream{Writer: failingWriter{}, closed: &atomic.Bool{}}},
		TapPolicy:  v1alpha1.FailurePolicyFail,
	}
	err := handler.HandleTCPReader(context.Background(), io.NopCloser(strings.NewReader("SENSORBODY")))
	if err == nil {
		t.Fatal("HandleTCPReader() = nil, want tap error")
	}
	if got := parserSink.String(); got != "" {
		t.Fatalf("parser payload = %q, want empty", got)
	}
}
