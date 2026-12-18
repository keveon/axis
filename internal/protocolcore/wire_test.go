package protocolcore

import (
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestLineCodecRoundTrip(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	go func() {
		parser := newLineCodec(client)
		_ = parser.WriteRegister(&RegisterMessage{Parser: "nwjc", Namespace: "sensors", Priority: 100, CodecPort: 9000})
		detect, err := parser.ReadDetect()
		if err != nil {
			t.Errorf("ReadDetect: %v", err)
			return
		}
		_ = parser.WriteResult(&DetectResultMessage{ID: detect.ID, Claim: true})
	}()

	core := newLineCodec(server)
	register, err := core.ReadRegister()
	if err != nil {
		t.Fatalf("ReadRegister: %v", err)
	}
	if register.Type != MessageTypeRegister || register.Parser != "nwjc" || register.Priority != 100 {
		t.Fatalf("register = %+v", register)
	}
	if err := core.WriteDetect(&DetectMessage{ID: "abc", Fields: map[string]string{"startMark": "7e7e"}, Frame: "fn4="}); err != nil {
		t.Fatalf("WriteDetect: %v", err)
	}
	result, err := core.ReadResult()
	if err != nil {
		t.Fatalf("ReadResult: %v", err)
	}
	if result.Type != MessageTypeDetectResult || result.ID != "abc" || !result.Claim {
		t.Fatalf("result = %+v", result)
	}
}

func TestReadDetect(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() {
		_, _ = client.Write([]byte("{\"type\":\"detect\",\"id\":\"x1\",\"fields\":{\"station\":\"0011\"},\"frame\":\"fn4=\"}\n"))
		<-time.After(50 * time.Millisecond)
	}()
	codec := newLineCodec(server)
	message, err := codec.ReadDetect()
	if err != nil {
		t.Fatalf("ReadDetect: %v", err)
	}
	if message.ID != "x1" || message.Fields["station"] != "0011" || message.Frame != "fn4=" {
		t.Fatalf("message = %+v", message)
	}
}

func TestReadRegisterRejectsInvalid(t *testing.T) {
	tests := map[string]string{
		"empty parser":      "{\"type\":\"register\",\"parser\":\"\",\"namespace\":\"sensors\",\"priority\":1,\"codecPort\":9000}",
		"negative priority": "{\"type\":\"register\",\"parser\":\"nwjc\",\"namespace\":\"sensors\",\"priority\":-1,\"codecPort\":9000}",
		"bad port":          "{\"type\":\"register\",\"parser\":\"nwjc\",\"namespace\":\"sensors\",\"priority\":1,\"codecPort\":70000}",
		"wrong type":        "{\"type\":\"detect\",\"id\":\"1\"}",
		"invalid json":      "{not json",
	}
	for name, line := range tests {
		t.Run(name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			go func() {
				_, _ = client.Write([]byte(line + "\n"))
				<-time.After(50 * time.Millisecond)
			}()
			codec := newLineCodec(server)
			_, err := codec.ReadRegister()
			if err == nil {
				t.Fatal("ReadRegister succeeded, want error")
			}
			var malformed *ErrMalformedMessage
			if !errors.As(err, &malformed) {
				t.Fatalf("ReadRegister error = %v, want *ErrMalformedMessage", err)
			}
		})
	}
}

func TestReadLineRejectsOversized(t *testing.T) {
	reader := strings.NewReader(strings.Repeat("a", maxLineBytes+1) + "\n")
	codec := newLineCodec(readWriter{reader})
	if _, err := codec.readLine(); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("readLine error = %v, want exceeds", err)
	}
}

func TestReadLineLongMessage(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 1000)
	line := append([]byte(`{"type":"detectResult","id":"`), payload...)
	line = append(line, []byte(`","claim":true}`)...)
	line = append(line, '\n')
	codec := newLineCodec(readWriter{bytes.NewReader(line)})
	result, err := codec.ReadResult()
	if err != nil {
		t.Fatalf("ReadResult: %v", err)
	}
	if !result.Claim {
		t.Fatal("claim = false, want true")
	}
}

// readWriter adapts an io.Reader to io.ReadWriter for read-only tests.
type readWriter struct {
	io.Reader
}

func (readWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
