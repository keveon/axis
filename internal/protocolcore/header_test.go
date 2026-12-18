package protocolcore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/identify"
)

// sl651Header is the SL651 header from design 4.3: start mark, center
// address, station address, password, function code, body length, body
// start mark. 14 bytes.
func sl651Header(t *testing.T) *identify.CompiledHeader {
	t.Helper()
	lengths := []int32{2, 1, 5, 2, 1, 2, 1}
	names := []string{"startMark", "centerAddress", "stationAddress", "password", "functionCode", "bodyLength", "bodyStartMark"}
	encodings := []axisv1alpha1.HeaderFieldEncoding{axisv1alpha1.HeaderFieldEncodingHex, "", "", "", "", "", ""}
	var offset int32
	fields := make([]axisv1alpha1.HeaderField, 0, len(names))
	for index, name := range names {
		fields = append(fields, axisv1alpha1.HeaderField{Name: name, Offset: offset, Length: lengths[index], Encoding: encodings[index]})
		offset += lengths[index]
	}
	header, err := identify.CompileHeader(&axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: "sl651", Namespace: "sensors"},
		Spec:       axisv1alpha1.ProtocolSpec{Header: fields},
	})
	if err != nil {
		t.Fatalf("CompileHeader: %v", err)
	}
	return header
}

// sl651Frame is a 14-byte header followed by a body and trailer.
var sl651Frame = []byte{
	0x7E, 0x7E, // start mark
	0x01,                         // center address
	0x00, 0x12, 0x34, 0x56, 0x78, // station address
	0x00, 0x00, // password
	0x32,       // function code
	0x00, 0x10, // body length (BCD "0010")
	0x02,                               // body start mark
	0xF1, 0xF1, 0x01, 0x02, 0x03, 0x04, // body bytes
	0x03, 0x7E, // end
}

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- connection
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	server := <-accepted
	t.Cleanup(func() { server.Close() })
	return client, server
}

func TestPeekFrameModeALeavesEveryByteForTheCodec(t *testing.T) {
	device, core := tcpPair(t)
	go func() { _, _ = device.Write(sl651Frame) }()
	reader := newFrameReader(core, 4096)

	frame, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, time.Second)
	if err != nil {
		t.Fatalf("peekFrame: %v", err)
	}
	if frame.Mode != ModeDirect {
		t.Fatalf("Mode = %v, want ModeDirect", frame.Mode)
	}
	if frame.Fields["startMark"] != "7e7e" || frame.Fields["stationAddress"] != "0012345678" || frame.Fields["functionCode"] != "32" {
		t.Fatalf("Fields = %v", frame.Fields)
	}
	// The whole frame is shorter than maxFrameBytes, so the prefix handed
	// to Detectors is the whole frame.
	if !bytes.Equal(frame.Prefix, sl651Frame) {
		t.Fatalf("Prefix = %x, want %x", frame.Prefix, sl651Frame)
	}
	// Nothing was consumed: a plain Read returns the whole frame.
	_ = device.Close()
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(rest, sl651Frame) {
		t.Fatalf("codec would receive %x, want the complete frame %x", rest, sl651Frame)
	}
}

func TestPeekFrameModeBConsumesReceiverHeaderOnly(t *testing.T) {
	device, core := tcpPair(t)
	header := receiverHeaderBytes(t, ReceiverHeader{Receiver: "ingress", Namespace: "sensors", Transport: "TCP", RemoteAddr: "10.0.0.9:51000", ReceivedAt: "2026-12-18T08:00:00Z"})
	go func() { _, _ = device.Write(append(header, sl651Frame...)) }()
	reader := newFrameReader(core, 4096)

	frame, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, time.Second)
	if err != nil {
		t.Fatalf("peekFrame: %v", err)
	}
	if frame.Mode != ModeViaDispatcher {
		t.Fatalf("Mode = %v, want ModeViaDispatcher", frame.Mode)
	}
	if frame.Receiver.Receiver != "ingress" || frame.Receiver.RemoteAddr != "10.0.0.9:51000" {
		t.Fatalf("Receiver = %+v", frame.Receiver)
	}
	_ = device.Close()
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(rest, sl651Frame) {
		t.Fatalf("codec would receive %x, want the frame without the Receiver header", rest)
	}
}

func TestPeekFrameWaitsForBytesArrivingLate(t *testing.T) {
	device, core := tcpPair(t)
	reader := newFrameReader(core, 4096)
	go func() {
		_, _ = device.Write(sl651Frame[:5])
		time.Sleep(50 * time.Millisecond)
		_, _ = device.Write(sl651Frame[5:])
	}()
	frame, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, time.Second)
	if err != nil {
		t.Fatalf("peekFrame: %v", err)
	}
	if frame.Fields["bodyLength"] != "0010" {
		t.Fatalf("Fields = %v", frame.Fields)
	}
}

func TestPeekFrameHeaderTimeout(t *testing.T) {
	_, core := tcpPair(t)
	reader := newFrameReader(core, 4096)
	_, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, 50*time.Millisecond)
	if !errors.Is(err, ErrHeaderTimeout) {
		t.Fatalf("peekFrame error = %v, want ErrHeaderTimeout", err)
	}
}

func TestPeekFrameHeaderTimeoutAfterPartialBytes(t *testing.T) {
	device, core := tcpPair(t)
	go func() { _, _ = device.Write(sl651Frame[:5]) }()
	reader := newFrameReader(core, 4096)
	_, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, 50*time.Millisecond)
	if !errors.Is(err, ErrHeaderTimeout) {
		t.Fatalf("peekFrame error = %v, want ErrHeaderTimeout", err)
	}
}

func TestPeekFrameRejectsHeaderLargerThanBuffer(t *testing.T) {
	_, core := tcpPair(t)
	// A 20-byte header against a 16-byte reader (bufio's minimum).
	var fields []axisv1alpha1.HeaderField
	for index := 0; index < 20; index++ {
		fields = append(fields, axisv1alpha1.HeaderField{Name: fmt.Sprintf("f%d", index), Offset: int32(index), Length: 1, Encoding: axisv1alpha1.HeaderFieldEncodingHex})
	}
	header, err := identify.CompileHeader(&axisv1alpha1.Protocol{
		ObjectMeta: metav1.ObjectMeta{Name: "wide", Namespace: "sensors"},
		Spec:       axisv1alpha1.ProtocolSpec{Header: fields},
	})
	if err != nil {
		t.Fatalf("CompileHeader: %v", err)
	}
	_, err = peekFrame(context.Background(), core, bufio.NewReaderSize(core, 16), header, 64, time.Second)
	if !errors.Is(err, ErrHeaderOverflow) {
		t.Fatalf("peekFrame error = %v, want ErrHeaderOverflow", err)
	}
}

func TestPeekFrameRejectsBadReceiverHeader(t *testing.T) {
	tests := map[string][]byte{
		"bad version":     {'A', 'X', 'I', 'S', 2, 0, 0, 0, 2, '{', '}'},
		"length too long": {'A', 'X', 'I', 'S', 1, 0xFF, 0xFF, 0xFF, 0xFF},
		"invalid json":    {'A', 'X', 'I', 'S', 1, 0, 0, 0, 2, '{', 'x'},
	}
	for name, payload := range tests {
		t.Run(name, func(t *testing.T) {
			device, core := tcpPair(t)
			go func() { _, _ = deviceWriter(device, payload) }()
			reader := newFrameReader(core, 4096)
			_, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, time.Second)
			if !errors.Is(err, ErrBadReceiverHeader) {
				t.Fatalf("peekFrame error = %v, want ErrBadReceiverHeader", err)
			}
		})
	}
}

func deviceWriter(connection net.Conn, payload []byte) (int, error) {
	return connection.Write(payload)
}

func TestPeekFrameRejectsNonBCDStationAddress(t *testing.T) {
	device, core := tcpPair(t)
	frame := bytes.Clone(sl651Frame)
	frame[4] = 0xAB // station address byte is not BCD
	go func() { _, _ = deviceWriter(device, frame) }()
	reader := newFrameReader(core, 4096)
	_, err := peekFrame(context.Background(), core, reader, sl651Header(t), 64, time.Second)
	if !errors.Is(err, identify.ErrInvalidHeaderBytes) {
		t.Fatalf("peekFrame error = %v, want ErrInvalidHeaderBytes", err)
	}
}

func receiverHeaderBytes(t *testing.T, header ReceiverHeader) []byte {
	t.Helper()
	payload := []byte(`{"receiver":"` + header.Receiver + `","namespace":"` + header.Namespace + `","transport":"` + header.Transport + `","remoteAddr":"` + header.RemoteAddr + `","receivedAt":"` + header.ReceivedAt + `"}`)
	buffer := make([]byte, 0, receiverHeaderFixed+len(payload))
	buffer = append(buffer, ReceiverHeaderMagic...)
	buffer = append(buffer, receiverHeaderVersion)
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(payload)))
	buffer = append(buffer, length[:]...)
	buffer = append(buffer, payload...)
	return buffer
}

func TestReadAndWriteDatagram(t *testing.T) {
	var stream bytes.Buffer
	if err := writeDatagram(&stream, []byte{0x7E, 0x7E, 0x01}); err != nil {
		t.Fatalf("writeDatagram: %v", err)
	}
	if stream.Len() != 7 {
		t.Fatalf("written %d bytes, want 4-byte prefix + 3", stream.Len())
	}
	payload, err := readDatagram(&stream, 4096)
	if err != nil {
		t.Fatalf("readDatagram: %v", err)
	}
	if !bytes.Equal(payload, []byte{0x7E, 0x7E, 0x01}) {
		t.Fatalf("payload = %x", payload)
	}
}

func TestReadDatagramRejectsOversized(t *testing.T) {
	var stream bytes.Buffer
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], 5000)
	stream.Write(prefix[:])
	if _, err := readDatagram(&stream, 4096); !errors.Is(err, ErrHeaderOverflow) {
		t.Fatalf("readDatagram error = %v, want ErrHeaderOverflow", err)
	}
	if _, err := readDatagram(bytes.NewReader(nil), 4096); !errors.Is(err, io.EOF) {
		t.Fatalf("readDatagram on empty stream error = %v, want io.EOF", err)
	}
}

func TestPeekFrameCapsPrefixAtMaxFrameBytes(t *testing.T) {
	device, core := tcpPair(t)
	go func() { _, _ = device.Write(sl651Frame) }()
	reader := newFrameReader(core, 4096)
	frame, err := peekFrame(context.Background(), core, reader, sl651Header(t), 16, time.Second)
	if err != nil {
		t.Fatalf("peekFrame: %v", err)
	}
	if !bytes.Equal(frame.Prefix, sl651Frame[:16]) {
		t.Fatalf("Prefix = %x, want the first 16 bytes", frame.Prefix)
	}
}
