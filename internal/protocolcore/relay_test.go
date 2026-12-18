package protocolcore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func awaitConn(t *testing.T, listener net.Listener) net.Conn {
	t.Helper()
	accepted := make(chan net.Conn, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- connection
	}()
	select {
	case connection := <-accepted:
		t.Cleanup(func() { connection.Close() })
		return connection
	case <-time.After(2 * time.Second):
		t.Fatalf("no connection arrived on %s", listener.Addr())
		return nil
	}
}

func dial(t *testing.T, address string) net.Conn {
	t.Helper()
	connection, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", address, err)
	}
	t.Cleanup(func() { connection.Close() })
	return connection
}

// TestRelayNormalExchange: the device sends, half-closes; the Codec reads
// everything, answers, closes. No dead letter.
func TestRelayNormalExchange(t *testing.T) {
	device, core := tcpPair(t)
	codecListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { codecListener.Close() })

	codecReady := make(chan []byte, 1)
	go func() {
		codec := awaitConn(t, codecListener)
		received, _ := io.ReadAll(codec)
		codecReady <- received
		_, _ = codec.Write([]byte("ack"))
		_ = codec.Close()
	}()

	deviceReader := bufio.NewReader(core)
	// Pre-buffered bytes, as after peekFrame.
	if _, err := device.Write([]byte("frame-")); err != nil {
		t.Fatalf("device write: %v", err)
	}
	if _, err := deviceReader.Peek(5); err != nil {
		t.Fatalf("peek: %v", err)
	}
	codec := dial(t, codecListener.Addr().String())

	deviceDone := make(chan error, 1)
	go func() {
		_, _ = device.Write([]byte("body"))
		halfClose(t, device)
		deviceDone <- nil
	}()
	<-deviceDone

	after, err := Relay(context.Background(), core, deviceReader, codec, time.Second, 4096)
	if err != nil {
		t.Fatalf("Relay: %v", err)
	}
	if after != nil {
		t.Fatalf("AfterParserClosed = %+v, want nil", after)
	}
	if got := <-codecReady; string(got) != "frame-body" {
		t.Fatalf("codec received %q, want %q", got, "frame-body")
	}
	device.SetReadDeadline(time.Now().Add(time.Second))
	ack := make([]byte, 3)
	if _, err := io.ReadFull(device, ack); err != nil || string(ack) != "ack" {
		t.Fatalf("device received %q, %v; want ack", ack, err)
	}
}

func halfClose(t *testing.T, connection net.Conn) {
	t.Helper()
	closer, ok := connection.(HalfCloseCloser)
	if !ok {
		t.Fatalf("%T cannot CloseWrite", connection)
	}
	if err := closer.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
}

// TestRelayParserClosesMidStream: the Codec closes after the device sent
// the first bytes and while it keeps sending. The relay returns
// ErrParserClosedMidStream and the drained bytes are reported.
func TestRelayParserClosesMidStream(t *testing.T) {
	device, core := tcpPair(t)
	codecListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { codecListener.Close() })
	go func() {
		codec := awaitConn(t, codecListener)
		buffer := make([]byte, 16)
		_, _ = codec.Read(buffer)
		_ = codec.Close()
	}()
	codec := dial(t, codecListener.Addr().String())

	deviceReader := bufio.NewReader(core)
	if _, err := device.Write([]byte("first")); err != nil {
		t.Fatalf("device write: %v", err)
	}
	if _, err := deviceReader.Peek(5); err != nil {
		t.Fatalf("peek: %v", err)
	}
	// Keep sending from the device for a while after the Codec closed.
	go func() {
		for index := 0; index < 20; index++ {
			if _, err := device.Write([]byte("late")); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	after, err := Relay(context.Background(), core, deviceReader, codec, 5*time.Second, 64)
	if !errors.Is(err, ErrParserClosedMidStream) {
		t.Fatalf("Relay error = %v, want ErrParserClosedMidStream", err)
	}
	if after == nil {
		t.Fatal("AfterParserClosed is nil")
	}
	if after.Total < 5 || len(after.Bytes) == 0 {
		t.Fatalf("after = %+v, want drained bytes and a total ≥ 5", after)
	}
	if len(after.Bytes) > 64 {
		t.Fatalf("drained %d bytes, want at most the record cap", len(after.Bytes))
	}
	if !bytes.HasPrefix(after.Bytes, []byte("late")) {
		t.Fatalf("drained = %q, want it to start with the late bytes", after.Bytes)
	}
}

// TestRelayIdleTimeout: no traffic in either direction ends the relay
// without a dead letter.
func TestRelayIdleTimeout(t *testing.T) {
	_, core := tcpPair(t)
	codecListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { codecListener.Close() })
	go func() { awaitConn(t, codecListener) }()
	codec := dial(t, codecListener.Addr().String())

	started := time.Now()
	after, err := Relay(context.Background(), core, bufio.NewReader(core), codec, 100*time.Millisecond, 4096)
	if err != nil {
		t.Fatalf("Relay: %v", err)
	}
	if after != nil {
		t.Fatalf("AfterParserClosed = %+v, want nil on idle", after)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("idle relay took %s, want about 100ms", elapsed)
	}
}
