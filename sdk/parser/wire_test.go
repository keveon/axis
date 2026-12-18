package parser

import (
	"bufio"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestRegistrationRoundTrip(t *testing.T) {
	core, parser := net.Pipe()
	defer core.Close()
	defer parser.Close()

	parserSide := NewRegistration(parser)
	registered := make(chan error, 1)
	go func() {
		registered <- parserSide.SendRegister(RegisterMessage{Parser: "nwjc", Namespace: "sensors", Priority: 100, CodecPort: 9000})
	}()

	// The core side reads the register line.
	coreReader := newTestReader(core)
	line := readLine(t, coreReader)
	if err := <-registered; err != nil {
		t.Fatalf("SendRegister: %v", err)
	}
	if string(line) != `{"type":"register","parser":"nwjc","namespace":"sensors","priority":100,"codecPort":9000}` {
		t.Fatalf("register line = %s", line)
	}

	go func() {
		_, _ = core.Write([]byte(`{"type":"detect","id":"c0a80102-0001","fields":{"stationAddress":"0012345678"},"frame":"fn4="}` + "\n"))
	}()
	message, err := parserSide.ReadDetect()
	if err != nil {
		t.Fatalf("ReadDetect: %v", err)
	}
	if message.ID != "c0a80102-0001" || message.Fields["stationAddress"] != "0012345678" || message.Frame != "fn4=" {
		t.Fatalf("detect = %+v", message)
	}
	done := make(chan struct{})
	go func() {
		if err := parserSide.WriteResult(DetectResultMessage{ID: message.ID, Claim: true}); err != nil {
			t.Errorf("WriteResult: %v", err)
		}
		close(done)
	}()
	result := readLine(t, coreReader)
	if string(result) != `{"type":"detectResult","id":"c0a80102-0001","claim":true}` {
		t.Fatalf("result line = %s", result)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("WriteResult did not finish")
	}
}

func TestSendRegisterValidates(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	registration := NewRegistration(left)
	if err := registration.SendRegister(RegisterMessage{Namespace: "sensors", CodecPort: 9000}); err == nil {
		t.Fatal("empty parser accepted")
	}
	if err := registration.SendRegister(RegisterMessage{Parser: "p", CodecPort: 9000}); err == nil {
		t.Fatal("empty namespace accepted")
	}
	if err := registration.SendRegister(RegisterMessage{Parser: "p", Namespace: "n", CodecPort: 0}); err == nil {
		t.Fatal("codecPort 0 accepted")
	}
}

func TestReadDetectRejectsWrongType(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	go func() { _, _ = right.Write([]byte("{\"type\":\"register\",\"parser\":\"x\"}\n")) }()
	_, err := NewRegistration(left).ReadDetect()
	var malformed *ErrMalformedMessage
	if !errors.As(err, &malformed) {
		t.Fatalf("ReadDetect error = %v, want *ErrMalformedMessage", err)
	}
}

func TestReadDetectReturnsErrorWhenConnectionCloses(t *testing.T) {
	left, right := net.Pipe()
	left.Close()
	right.Close()
	if _, err := NewRegistration(left).ReadDetect(); err == nil {
		t.Fatal("ReadDetect on a closed connection succeeded")
	}
}

type testReader struct {
	reader *bufio.Reader
}

func newTestReader(connection io.Reader) *testReader {
	return &testReader{reader: bufio.NewReader(connection)}
}

func readLine(t *testing.T, reader *testReader) []byte {
	t.Helper()
	line, err := reader.reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("ReadBytes: %v", err)
	}
	return line[:len(line)-1]
}
