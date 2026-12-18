package protocolcore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"

	axisv1alpha1 "github.com/keveon/axis/internal/apis/v1alpha1"
	"github.com/keveon/axis/internal/deadletter"
)

// recordingSink collects dead letters in memory.
type recordingSink struct {
	mu      sync.Mutex
	records []deadletter.Record
}

func (sink *recordingSink) Publish(_ context.Context, record deadletter.Record) error {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	sink.records = append(sink.records, record)
	return nil
}

func (sink *recordingSink) all() []deadletter.Record {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return append([]deadletter.Record(nil), sink.records...)
}

func (sink *recordingSink) waitFor(t *testing.T, count int) []deadletter.Record {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if records := sink.all(); len(records) >= count {
			return records
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("dead letters = %d, want %d", len(sink.all()), count)
	return nil
}

// fakeParser is a Parser process: a registration connection plus a Codec
// listener. claim decides how its Detector answers.
type fakeParser struct {
	name       string
	priority   int32
	claim      bool
	delay      time.Duration
	codec      net.Listener
	seen       chan *DetectMessage
	codecConns chan net.Conn
}

func startFakeParser(t *testing.T, name string, priority int32, claim bool) *fakeParser {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("codec listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	parser := &fakeParser{
		name:       name,
		priority:   priority,
		claim:      claim,
		codec:      listener,
		seen:       make(chan *DetectMessage, 16),
		codecConns: make(chan net.Conn, 16),
	}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			parser.codecConns <- connection
		}
	}()
	return parser
}

// register connects to the core and stays registered until the test ends.
func (parser *fakeParser) register(t *testing.T, address string, namespace string) {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatalf("register dial: %v", err)
	}
	t.Cleanup(func() { connection.Close() })
	codec := newLineCodec(connection)
	if err := codec.WriteRegister(&RegisterMessage{
		Parser:    parser.name,
		Namespace: namespace,
		Priority:  parser.priority,
		CodecPort: int32(parser.codec.Addr().(*net.TCPAddr).Port),
	}); err != nil {
		t.Fatalf("WriteRegister: %v", err)
	}
	go func() {
		for {
			message, err := codec.ReadDetect()
			if err != nil {
				return
			}
			parser.seen <- message
			time.Sleep(parser.delay)
			_ = codec.WriteResult(&DetectResultMessage{ID: message.ID, Claim: parser.claim})
		}
	}()
}

// testCore starts a Server on a loopback port with the given Protocol
// config and returns its address, the sink and the server.
type coreFixture struct {
	address string
	server  *Server
	sink    *recordingSink
	config  *ProtocolConfig
}

func startCore(t *testing.T, transport axisv1alpha1.Transport, detectorTimeout time.Duration, options ...func(*Config)) coreFixture {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("core listen: %v", err)
	}
	header := sl651Header(t)
	config := &ProtocolConfig{
		Header:          header,
		DetectorTimeout: detectorTimeout,
		MaxFrameBytes:   64,
		BufferSize:      4096,
		Transport:       transport,
	}
	sink := &recordingSink{}
	serverConfig := Config{Namespace: "sensors", Protocol: "sl651", HeaderTimeout: time.Second, DialTimeout: time.Second, IdleTimeout: 30 * time.Second, MaxRecordBytes: 8192}
	for _, option := range options {
		option(&serverConfig)
	}
	server := NewServer(
		serverConfig,
		&StaticProtocolSource{Config: config},
		deadletter.NewQueue(16, sink),
		NewMetrics(prometheus.NewRegistry()),
		logr.Discard(),
	)
	ctx, cancel := context.WithCancel(context.Background())
	server.deadLetters.Start(ctx)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(ctx, listener)
	}()
	// Registered first so it runs last: by then every test connection is
	// closed, Serve has returned, and no goroutine logs into a finished test.
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		select {
		case <-served:
		case <-time.After(5 * time.Second):
			t.Error("server did not stop")
		}
		server.deadLetters.Stop()
	})
	// Wait until the server is accepting.
	probe, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("probe core: %v", err)
	}
	probe.Close()
	return coreFixture{address: listener.Addr().String(), server: server, sink: sink, config: config}
}

func connectDevice(t *testing.T, address string) net.Conn {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatalf("device dial: %v", err)
	}
	t.Cleanup(func() { connection.Close() })
	return connection
}

func awaitDetect(t *testing.T, parser *fakeParser) *DetectMessage {
	t.Helper()
	select {
	case message := <-parser.seen:
		return message
	case <-time.After(2 * time.Second):
		t.Fatalf("parser %s saw no detect request", parser.name)
		return nil
	}
}

func awaitCodec(t *testing.T, parser *fakeParser) net.Conn {
	t.Helper()
	select {
	case connection := <-parser.codecConns:
		t.Cleanup(func() { connection.Close() })
		return connection
	case <-time.After(2 * time.Second):
		t.Fatalf("parser %s codec got no connection", parser.name)
		return nil
	}
}

func TestServerForwardsDeviceBytesToClaimingParser(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	nwjc := startFakeParser(t, "nwjc", 100, true)
	standard := startFakeParser(t, "standard", 100, false)
	nwjc.register(t, fixture.address, "sensors")
	standard.register(t, fixture.address, "sensors")

	device := connectDevice(t, fixture.address)
	if _, err := device.Write(sl651Frame); err != nil {
		t.Fatalf("device write: %v", err)
	}
	message := awaitDetect(t, nwjc)
	if message.Fields["stationAddress"] != "0012345678" || message.Fields["startMark"] != "7e7e" {
		t.Fatalf("detect fields = %v", message.Fields)
	}
	if message.Frame == "" {
		t.Fatal("detect frame is empty")
	}
	awaitDetect(t, standard)

	codec := awaitCodec(t, nwjc)
	codec.SetReadDeadline(time.Now().Add(2 * time.Second))
	received := make([]byte, len(sl651Frame))
	if _, err := io.ReadFull(codec, received); err != nil {
		t.Fatalf("codec read: %v", err)
	}
	if string(received) != string(sl651Frame) {
		t.Fatalf("codec received %x, want the complete frame %x", received, sl651Frame)
	}
	// The Codec's answer reaches the device.
	if _, err := codec.Write([]byte{0x7E, 0x7E, 0x01}); err != nil {
		t.Fatalf("codec write: %v", err)
	}
	device.SetReadDeadline(time.Now().Add(2 * time.Second))
	ack := make([]byte, 3)
	if _, err := io.ReadFull(device, ack); err != nil {
		t.Fatalf("device read: %v", err)
	}
	if fixture.sink.all() != nil {
		t.Fatalf("dead letters = %v, want none", fixture.sink.all())
	}
	if fixture.server.Registry().Len() != 2 {
		t.Fatalf("registered endpoints = %d, want 2", fixture.server.Registry().Len())
	}
}

func TestServerSelectsLowestPriorityWhenBothClaim(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	high := startFakeParser(t, "high", 200, true)
	low := startFakeParser(t, "low", 10, true)
	high.register(t, fixture.address, "sensors")
	low.register(t, fixture.address, "sensors")

	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame)
	awaitDetect(t, high)
	awaitDetect(t, low)
	awaitCodec(t, low)
	select {
	case connection := <-high.codecConns:
		connection.Close()
		t.Fatal("high-priority Parser received a Codec connection")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestServerWritesNoParserWhenNobodyClaims(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, 100*time.Millisecond)
	declining := startFakeParser(t, "declining", 100, false)
	declining.register(t, fixture.address, "sensors")
	silent := startFakeParser(t, "silent", 100, true)
	silent.register(t, fixture.address, "sensors")
	silent.delay = time.Hour // never answers in time

	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame)
	awaitDetect(t, declining)

	records := fixture.sink.waitFor(t, 1)
	record := records[0]
	if record.Reason != deadletter.ReasonNoParser {
		t.Fatalf("reason = %s, want NoParser", record.Reason)
	}
	if record.Protocol != "sl651" || record.Namespace != "sensors" || record.Receiver != "" || record.RemoteAddr != "" {
		t.Fatalf("record = %+v", record)
	}
	if record.BytesStored == 0 || record.BytesTotal == 0 {
		t.Fatalf("record stores no bytes: %+v", record)
	}
	if record.Message == "" {
		t.Fatal("record has no message")
	}
	// The device side is closed.
	device.SetReadDeadline(time.Now().Add(2 * time.Second))
	buffer := make([]byte, 1)
	if _, err := device.Read(buffer); !errors.Is(err, io.EOF) {
		t.Fatalf("device read = %v, want EOF", err)
	}
}

func TestServerWritesNoParserWhenRegistryIsEmpty(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, 50*time.Millisecond)
	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame)
	records := fixture.sink.waitFor(t, 1)
	if records[0].Reason != deadletter.ReasonNoParser {
		t.Fatalf("reason = %s, want NoParser", records[0].Reason)
	}
}

func TestServerWritesNoParserOnHeaderTimeout(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, 50*time.Millisecond, func(config *Config) {
		config.HeaderTimeout = 50 * time.Millisecond
	})
	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame[:3])
	records := fixture.sink.waitFor(t, 1)
	if records[0].Reason != deadletter.ReasonNoParser || records[0].BytesStored != 3 {
		t.Fatalf("record = %+v, want NoParser with the 3 buffered bytes", records[0])
	}
}

func TestServerRemovesParserAndWritesNoParserWhenCodecUnreachable(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	parser := startFakeParser(t, "gone", 100, true)
	parser.register(t, fixture.address, "sensors")
	// Close the Codec listener so the dial fails, while the registration
	// stays open.
	parser.codec.Close()

	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame)
	awaitDetect(t, parser)
	records := fixture.sink.waitFor(t, 1)
	if records[0].Reason != deadletter.ReasonNoParser {
		t.Fatalf("reason = %s, want NoParser", records[0].Reason)
	}
	if fixture.server.Registry().Len() != 0 {
		t.Fatalf("registry still holds the unreachable Parser: %d", fixture.server.Registry().Len())
	}
}

func TestServerWritesParserClosedMidStream(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	parser := startFakeParser(t, "closer", 100, true)
	parser.register(t, fixture.address, "sensors")

	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame)
	awaitDetect(t, parser)
	codec := awaitCodec(t, parser)
	// Read the frame, then close while the device keeps sending.
	buffer := make([]byte, len(sl651Frame))
	_, _ = io.ReadFull(codec, buffer)
	codec.Close()
	go func() {
		for index := 0; index < 30; index++ {
			if _, err := device.Write([]byte("late")); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	records := fixture.sink.waitFor(t, 1)
	record := records[0]
	if record.Reason != deadletter.ReasonParserClosedMidStream {
		t.Fatalf("reason = %s, want ParserClosedMidStream", record.Reason)
	}
	if record.Parser != "closer" {
		t.Fatalf("parser = %q, want closer", record.Parser)
	}
	if record.BytesStored == 0 || record.BytesTotal < 5 {
		t.Fatalf("record = %+v, want drained bytes after the close", record)
	}
}

func TestServerModeBKeepsReceiverFieldsForDeadLetters(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, 50*time.Millisecond)
	device := connectDevice(t, fixture.address)
	header := receiverHeaderBytes(t, ReceiverHeader{Receiver: "ingress", Namespace: "sensors", Transport: "TCP", RemoteAddr: "10.0.0.9:51000", ReceivedAt: "2026-12-18T08:00:00Z"})
	_, _ = device.Write(append(header, sl651Frame...))
	records := fixture.sink.waitFor(t, 1)
	record := records[0]
	if record.Receiver != "ingress" || record.RemoteAddr != "10.0.0.9:51000" || record.ReceivedAt != "2026-12-18T08:00:00Z" || record.Transport != "TCP" {
		t.Fatalf("record = %+v, want the Receiver header fields", record)
	}
	subject := deadletter.Subject("axis-deadletter", record)
	if subject != "axis-deadletter.sensors.ingress.NoParser" {
		t.Fatalf("subject = %s", subject)
	}
}

func TestServerModeASubjectUsesProtocolName(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, 50*time.Millisecond)
	device := connectDevice(t, fixture.address)
	_, _ = device.Write(sl651Frame[:2])
	records := fixture.sink.waitFor(t, 1)
	if subject := deadletter.Subject("axis-deadletter", records[0]); subject != "axis-deadletter.sensors.sl651.NoParser" {
		t.Fatalf("subject = %s", subject)
	}
}

func TestServerRejectsRegistrationFromAnotherNamespace(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	connection, err := net.Dial("tcp", fixture.address)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer connection.Close()
	codec := newLineCodec(connection)
	_ = codec.WriteRegister(&RegisterMessage{Parser: "foreign", Namespace: "other", Priority: 1, CodecPort: 9000})
	// The server closes the connection: the read ends.
	if _, err := codec.reader.Read(make([]byte, 1)); err == nil {
		t.Fatal("registration from another namespace was not closed")
	}
	if fixture.server.Registry().Len() != 0 {
		t.Fatal("foreign registration entered the registry")
	}
}

func TestServerRejectsMalformedRegistration(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	connection, err := net.Dial("tcp", fixture.address)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer connection.Close()
	_, _ = connection.Write([]byte("{\"type\":\"register\",\"parser\":\"x\"}\n"))
	if _, err := bufio.NewReader(connection).Read(make([]byte, 1)); err == nil {
		t.Fatal("malformed registration was not closed")
	}
}

func TestServerUnregistersWhenRegistrationConnectionEnds(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportTCP, time.Second)
	parser := startFakeParser(t, "leaving", 100, true)
	connection, err := net.Dial("tcp", fixture.address)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	codec := newLineCodec(connection)
	_ = codec.WriteRegister(&RegisterMessage{Parser: parser.name, Namespace: "sensors", Priority: 100, CodecPort: 9001})
	deadline := time.Now().Add(2 * time.Second)
	for fixture.server.Registry().Len() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fixture.server.Registry().Len() != 1 {
		t.Fatal("parser did not register")
	}
	connection.Close()
	for fixture.server.Registry().Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fixture.server.Registry().Len() != 0 {
		t.Fatal("parser stayed registered after its connection closed")
	}
}

func TestServerUdpDatagramsSelectParsersPerDatagram(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportUDP, time.Second)
	always := startFakeParser(t, "always", 100, true)
	always.register(t, fixture.address, "sensors")

	device := connectDevice(t, fixture.address)
	// Two datagrams on one connection.
	first := datagramBytes(sl651Frame)
	second := datagramBytes(sl651Frame)
	if _, err := device.Write(append(first, second...)); err != nil {
		t.Fatalf("device write: %v", err)
	}
	for index := 0; index < 2; index++ {
		awaitDetect(t, always)
		codec := awaitCodec(t, always)
		codec.SetReadDeadline(time.Now().Add(2 * time.Second))
		buffer := make([]byte, 4+len(sl651Frame))
		if _, err := io.ReadFull(codec, buffer); err != nil {
			t.Fatalf("codec read: %v", err)
		}
		if buffer[0] != 0 || buffer[1] != 0 || int(buffer[2])<<8|int(buffer[3]) != len(sl651Frame) {
			t.Fatalf("datagram prefix = %x, want length %d", buffer[:4], len(sl651Frame))
		}
	}
	if fixture.sink.all() != nil {
		t.Fatalf("dead letters = %v, want none", fixture.sink.all())
	}
}

func TestServerUdpDatagramWithoutParserIsADeadLetter(t *testing.T) {
	fixture := startCore(t, axisv1alpha1.TransportUDP, 50*time.Millisecond)
	device := connectDevice(t, fixture.address)
	_, _ = device.Write(datagramBytes(sl651Frame))
	records := fixture.sink.waitFor(t, 1)
	if records[0].Reason != deadletter.ReasonNoParser || records[0].BytesTotal != len(sl651Frame) {
		t.Fatalf("record = %+v", records[0])
	}
}

// datagramBytes frames a UDP datagram the way the Receiver forwards it.
func datagramBytes(payload []byte) []byte {
	framed := make([]byte, 4+len(payload))
	framed[0] = byte(len(payload) >> 24)
	framed[1] = byte(len(payload) >> 16)
	framed[2] = byte(len(payload) >> 8)
	framed[3] = byte(len(payload))
	copy(framed[4:], payload)
	return framed
}

// TestDetectFieldsAreJSON ensures the wire form of fields is a flat string
// map, as the Parser contract documents.
func TestDetectFieldsAreJSON(t *testing.T) {
	message := &DetectMessage{Type: MessageTypeDetect, ID: "1", Fields: map[string]string{"stationAddress": "0012345678"}, Frame: "fn4="}
	encoded, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	fields, ok := decoded["fields"].(map[string]any)
	if !ok || fields["stationAddress"] != "0012345678" {
		t.Fatalf("fields = %v", decoded["fields"])
	}
}
