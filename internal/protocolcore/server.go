package protocolcore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"

	"github.com/keveon/axis/internal/deadletter"
)

// Config bounds the core process. Timeouts come from environment variables
// the Operator injects; the header and Detector parameters come from the
// Protocol object and are read through the ProtocolSource per connection.
type Config struct {
	Namespace string
	Protocol  string
	// HeaderTimeout bounds waiting for the declared header to arrive.
	HeaderTimeout time.Duration
	// DialTimeout bounds connecting a Parser's Codec.
	DialTimeout time.Duration
	// IdleTimeout ends a handed-over connection with no traffic in either
	// direction.
	IdleTimeout time.Duration
	// MaxRecordBytes is the raw payload cap per dead letter.
	MaxRecordBytes int
}

// Dialer connects a Codec. Tests replace it.
type Dialer func(ctx context.Context, address string) (net.Conn, error)

// ProtocolSource supplies the compiled Protocol config. *ProtocolWatcher is
// the production implementation; tests use a static one.
type ProtocolSource interface {
	Snapshot() *ProtocolConfig
}

// StaticProtocolSource never changes. It exists for tests.
type StaticProtocolSource struct{ Config *ProtocolConfig }

// Snapshot implements ProtocolSource.
func (source *StaticProtocolSource) Snapshot() *ProtocolConfig { return source.Config }

// Server is the Protocol core process. It accepts device connections and
// Parser registrations on one port and contains no protocol knowledge.
type Server struct {
	config      Config
	registry    *Registry
	protocols   ProtocolSource
	deadLetters *deadletter.Queue
	metrics     *Metrics
	dial        Dialer
	log         logr.Logger

	// published tracks the Parser keys currently set on the gauge so stale
	// series are removed when a Parser unregisters.
	published map[string]struct{}
	publishMu sync.Mutex
}

// NewServer returns a Server.
func NewServer(
	config Config,
	protocols ProtocolSource,
	deadLetters *deadletter.Queue,
	metrics *Metrics,
	logger logr.Logger,
) *Server {
	return &Server{
		config:      config,
		registry:    NewRegistry(),
		protocols:   protocols,
		deadLetters: deadLetters,
		metrics:     metrics,
		dial:        defaultDialer,
		log:         logger,
		published:   make(map[string]struct{}),
	}
}

// SetDialer replaces the Codec dialer.
func (server *Server) SetDialer(dialer Dialer) {
	server.dial = dialer
}

// Registry exposes the registration table.
func (server *Server) Registry() *Registry {
	return server.registry
}

func defaultDialer(ctx context.Context, address string) (net.Conn, error) {
	dialer := net.Dialer{}
	return dialer.DialContext(ctx, "tcp", address)
}

// Serve accepts connections until the listener closes or the context ends.
func (server *Server) Serve(ctx context.Context, listener net.Listener) error {
	go server.trackRegistry(ctx)
	var wg sync.WaitGroup
	for {
		connection, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			return fmt.Errorf("accept: %w", err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			server.handle(ctx, connection)
		}()
	}
}

// trackRegistry publishes the registered endpoint count per Parser as a
// gauge. The Operator scrapes it to write the Parser Registered condition.
func (server *Server) trackRegistry(ctx context.Context) {
	ticker := time.NewTicker(registryScrapeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			server.publishRegistered()
		}
	}
}

const registryScrapeInterval = 2 * time.Second

func (server *Server) publishRegistered() {
	server.publishMu.Lock()
	defer server.publishMu.Unlock()
	counts := server.registry.RegisteredParsers()
	published := make(map[string]struct{}, len(counts))
	for key, count := range counts {
		namespace, parser, ok := splitParserKey(key)
		if !ok {
			continue
		}
		published[key] = struct{}{}
		server.metrics.RegisteredParsers.WithLabelValues(namespace, server.config.Protocol, parser).Set(float64(count))
	}
	// Drop gauges of Parsers whose last endpoint went away.
	for key := range server.published {
		if _, present := published[key]; !present {
			namespace, parser, _ := splitParserKey(key)
			server.metrics.RegisteredParsers.DeleteLabelValues(namespace, server.config.Protocol, parser)
			delete(server.published, key)
		}
	}
	server.published = published
}

// handle classifies one accepted connection and runs it to completion. The
// three kinds of connection share the port and are told apart by their
// first bytes (design 2.3): '{' is a Parser registration, the AXIS magic is
// a Dispatcher-forwarded device connection, anything else is a raw device
// connection.
func (server *Server) handle(ctx context.Context, connection net.Conn) {
	defer connection.Close()
	config := server.protocols.Snapshot()
	if config == nil {
		server.log.Error(nil, "Protocol config not loaded; closing connection", "peer", connection.RemoteAddr())
		return
	}
	reader := bufio.NewReaderSize(connection, max(config.BufferSize, minFrameBuffer))
	if err := connection.SetReadDeadline(time.Now().Add(server.config.HeaderTimeout)); err != nil {
		server.log.Error(err, "set header deadline")
		return
	}
	first, err := reader.Peek(1)
	if err != nil {
		server.log.V(1).Info("connection ended before the first byte", "peer", connection.RemoteAddr(), "error", err.Error())
		return
	}
	if first[0] == '{' {
		// Registration reads block until a Detector answers; the header
		// deadline no longer applies.
		_ = connection.SetReadDeadline(time.Time{})
		server.handleRegistration(ctx, connection, reader)
		return
	}
	if config.Transport == "UDP" {
		server.handleDatagrams(ctx, connection, reader, config)
		return
	}
	server.handleStream(ctx, connection, reader, config)
}

// handleStream serves a TCP device connection in mode (a) or (b).
func (server *Server) handleStream(ctx context.Context, connection net.Conn, reader *bufio.Reader, config *ProtocolConfig) {
	started := time.Now()
	frame, err := peekFrame(ctx, connection, reader, config.Header, config.MaxFrameBytes, server.config.HeaderTimeout)
	if err != nil {
		server.rejectConnection(ctx, frame, config, bufferedBytes(reader), reader.Buffered(), err, nil)
		return
	}
	outcome := server.detect(ctx, config, frame, started)
	if outcome.Winner == nil {
		server.countConnection("deadletter")
		server.rejectConnection(ctx, frame, config, bufferedBytes(reader), reader.Buffered(), errNoParser, outcome)
		return
	}
	codec, err := server.connectCodec(ctx, outcome.Winner)
	if err != nil {
		server.countConnection("deadletter")
		server.rejectConnection(ctx, frame, config, bufferedBytes(reader), reader.Buffered(), fmt.Errorf("%w: %w", errCodecUnreachable, err), outcome)
		return
	}
	server.countConnection("forwarded")
	server.log.V(1).Info("connection forwarded",
		"parser", outcome.Winner.Parser,
		"mode", frame.Mode,
		"remoteAddr", frame.Receiver.RemoteAddr,
		"detect", time.Since(started),
	)
	afterClose, err := Relay(ctx, connection, reader, codec, server.config.IdleTimeout, server.config.MaxRecordBytes)
	switch {
	case errors.Is(err, ErrParserClosedMidStream):
		server.writeDeadLetter(frame, config, deadletter.ReasonParserClosedMidStream, outcome.Winner.Parser,
			afterClose.Bytes, afterClose.Total, "Parser closed the connection while the device was still sending")
	case err != nil && ctx.Err() == nil:
		server.countConnection("error")
		server.log.Error(err, "relay ended with an error", "parser", outcome.Winner.Parser)
	}
}

// connectCodec dials the winning Parser's Codec. A Parser that cannot be
// reached is removed from the registry (design 3.6): its registration
// connection is the only proof it is alive, and the Codec port not
// answering means the Pod is gone or not listening.
func (server *Server) connectCodec(ctx context.Context, endpoint *Endpoint) (net.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, server.config.DialTimeout)
	defer cancel()
	codec, err := server.dial(dialCtx, endpoint.CodecAddress())
	if err != nil {
		server.metrics.DialErrors.WithLabelValues(server.config.Namespace, server.config.Protocol, endpoint.Parser).Inc()
		server.registry.Remove(endpoint.Key())
		server.publishRegistered()
		return nil, fmt.Errorf("dial codec %s: %w", endpoint.CodecAddress(), err)
	}
	return codec, nil
}

// handleDatagrams serves a UDP-forwarded connection: length-prefixed
// datagrams, each detected on its own because datagrams are unrelated.
// Mode (b) puts the Receiver header once at the start of the connection.
func (server *Server) handleDatagrams(ctx context.Context, connection net.Conn, reader *bufio.Reader, config *ProtocolConfig) {
	frame := &preParsedFrame{}
	if hasReceiverHeader(reader) {
		receiverHeader, err := consumeReceiverHeader(reader)
		if err != nil {
			server.log.Error(err, "drop connection with malformed Receiver header", "peer", connection.RemoteAddr())
			return
		}
		frame.Mode = ModeViaDispatcher
		frame.Receiver = *receiverHeader
	}
	var writeMutex sync.Mutex
	var readers sync.WaitGroup
	defer func() {
		_ = connection.Close()
		readers.Wait()
	}()
	for {
		datagram, err := readDatagram(reader, config.BufferSize)
		if err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				server.log.Error(err, "read datagram")
			}
			return
		}
		started := time.Now()
		outcome := server.detectDatagram(ctx, config, frame, datagram, started)
		if outcome.Winner == nil {
			server.countConnection("deadletter")
			server.rejectConnection(ctx, frame, config, datagram, len(datagram), errNoParser, outcome)
			continue
		}
		codec, err := server.connectCodec(ctx, outcome.Winner)
		if err != nil {
			server.countConnection("deadletter")
			server.rejectConnection(ctx, frame, config, datagram, len(datagram), fmt.Errorf("%w: %w", errCodecUnreachable, err), outcome)
			continue
		}
		if err := writeDatagram(codec, datagram); err != nil {
			_ = codec.Close()
			server.countConnection("error")
			server.log.Error(err, "write datagram to codec", "parser", outcome.Winner.Parser)
			continue
		}
		server.countConnection("forwarded")
		readers.Add(1)
		go func(codec net.Conn) {
			defer readers.Done()
			defer codec.Close()
			_ = codec.SetReadDeadline(time.Now().Add(server.config.IdleTimeout))
			buffer := make([]byte, 32*1024)
			for {
				count, err := codec.Read(buffer)
				if count > 0 {
					writeMutex.Lock()
					_, writeErr := connection.Write(buffer[:count])
					writeMutex.Unlock()
					if writeErr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}(codec)
	}
}

// hasReceiverHeader reports whether the buffered bytes start with the AXIS
// magic. It does not wait for bytes that have not arrived.
func hasReceiverHeader(reader *bufio.Reader) bool {
	size := min(len(ReceiverHeaderMagic), reader.Buffered())
	if size == 0 {
		return false
	}
	prefix, err := reader.Peek(size)
	if err != nil {
		return false
	}
	return bytes.HasPrefix(ReceiverHeaderMagic, prefix)
}

// detect runs one Detector round for a TCP connection and records its
// duration.
func (server *Server) detect(ctx context.Context, config *ProtocolConfig, frame *preParsedFrame, started time.Time) *DetectOutcome {
	outcome := server.runRound(ctx, config, frame.Fields, frame.Prefix)
	server.metrics.DetectDuration.WithLabelValues(server.config.Namespace, server.config.Protocol).Observe(time.Since(started).Seconds())
	return outcome
}

// detectDatagram pre-parses one datagram and runs a Detector round on it.
// The datagram is self-contained, so an incomplete header is final.
func (server *Server) detectDatagram(ctx context.Context, config *ProtocolConfig, frame *preParsedFrame, datagram []byte, started time.Time) *DetectOutcome {
	if len(datagram) < config.Header.Size() {
		return &DetectOutcome{}
	}
	fields, err := config.Header.Parse(datagram)
	if err != nil {
		return &DetectOutcome{}
	}
	frame.Fields = fields
	frame.Prefix = datagram[:min(config.MaxFrameBytes, len(datagram))]
	outcome := server.runRound(ctx, config, fields, frame.Prefix)
	server.metrics.DetectDuration.WithLabelValues(server.config.Namespace, server.config.Protocol).Observe(time.Since(started).Seconds())
	return outcome
}

func (server *Server) runRound(ctx context.Context, config *ProtocolConfig, fields map[string]string, prefix []byte) *DetectOutcome {
	endpoints := server.registry.Endpoints()
	message := &DetectMessage{
		ID:     uuid.NewString(),
		Fields: fields,
		Frame:  base64.StdEncoding.EncodeToString(prefix),
	}
	outcome, err := runDetectRound(ctx, endpoints, message, config.DetectorTimeout)
	if err != nil {
		server.log.Error(err, "detector round")
		return &DetectOutcome{}
	}
	parsers := make(map[string]string, len(endpoints))
	for _, endpoint := range endpoints {
		parsers[endpoint.Key()] = endpoint.Parser
	}
	for key, result := range outcome.Results {
		server.metrics.DetectorAnswers.WithLabelValues(server.config.Namespace, server.config.Protocol, parsers[key], result).Inc()
	}
	return outcome
}

// errNoParser marks "no Parser claimed this frame".
var errNoParser = errors.New("no Parser claimed the frame")

// errCodecUnreachable marks a frame whose selected Parser could not be
// connected. It is a NoParser dead letter (design 3.6): the Parser was
// chosen but cannot take the connection.
var errCodecUnreachable = errors.New("selected Parser is unreachable")

// rejectConnection closes a connection that cannot be served and writes the
// matching dead letter. Malformed Receiver headers are not dead letters:
// the sender cannot be identified. Neither is a read that ended before any
// byte arrived.
func (server *Server) rejectConnection(
	ctx context.Context,
	frame *preParsedFrame,
	config *ProtocolConfig,
	payload []byte,
	total int,
	err error,
	outcome *DetectOutcome,
) {
	switch {
	case errors.Is(err, ErrBadReceiverHeader):
		server.log.Error(err, "drop connection with malformed Receiver header")
	case errors.Is(err, ErrHeaderTimeout), errors.Is(err, ErrHeaderOverflow):
		server.writeDeadLetter(frame, config, deadletter.ReasonNoParser, "", payload, total, err.Error())
	case errors.Is(err, errNoParser):
		server.writeDeadLetter(frame, config, deadletter.ReasonNoParser, "", payload, total, describeNoParser(outcome))
	case errors.Is(err, errCodecUnreachable):
		parser := ""
		if outcome != nil && outcome.Winner != nil {
			parser = outcome.Winner.Parser
		}
		server.writeDeadLetter(frame, config, deadletter.ReasonNoParser, parser, payload, total, err.Error())
	default:
		if ctx.Err() == nil && !errors.Is(err, io.EOF) {
			server.log.Error(err, "drop connection")
		}
	}
}

func describeNoParser(outcome *DetectOutcome) string {
	if outcome == nil || len(outcome.Results) == 0 {
		return "no Parser is registered with this Protocol"
	}
	claims, declines, timeouts := 0, 0, 0
	for _, result := range outcome.Results {
		switch result {
		case DetectorResultClaim:
			claims++
		case DetectorResultTimeout:
			timeouts++
		default:
			declines++
		}
	}
	return fmt.Sprintf("no Parser claimed the frame: %d declined, %d timed out, %d claimed", declines, timeouts, claims)
}

func (server *Server) countConnection(result string) {
	server.metrics.Connections.WithLabelValues(server.config.Namespace, server.config.Protocol, result).Inc()
}

// writeDeadLetter fills the record from the frame and offers it to the
// queue. Best effort: a full queue drops the record and counts it.
func (server *Server) writeDeadLetter(
	frame *preParsedFrame,
	config *ProtocolConfig,
	reason string,
	parser string,
	payload []byte,
	total int,
	message string,
) {
	record := deadletter.NewRecord(reason, payload, server.config.MaxRecordBytes)
	record.Transport = string(config.Transport)
	record.Protocol = server.config.Protocol
	record.Parser = parser
	record.Message = message
	record.BytesTotal = total
	if frame != nil && frame.Mode == ModeViaDispatcher {
		record.Receiver = frame.Receiver.Receiver
		record.Namespace = frame.Receiver.Namespace
		record.RemoteAddr = frame.Receiver.RemoteAddr
		record.ReceivedAt = frame.Receiver.ReceivedAt
		if frame.Receiver.Transport != "" {
			record.Transport = frame.Receiver.Transport
		}
	} else {
		record.Namespace = server.config.Namespace
	}
	if err := server.deadLetters.Offer(record); err != nil {
		server.log.Info("dead letter dropped", "id", record.ID, "reason", reason, "error", err.Error())
		return
	}
	server.log.Info("dead letter",
		"id", record.ID,
		"reason", reason,
		"bytesStored", record.BytesStored,
		"truncated", record.Truncated,
		"remoteAddr", record.RemoteAddr,
		"message", message,
	)
}

// handleRegistration reads the register message, adds the endpoint and
// keeps routing answers until the connection ends. The connection staying
// open is what keeps the endpoint registered.
func (server *Server) handleRegistration(ctx context.Context, connection net.Conn, reader *bufio.Reader) {
	// Reuse the reader that peeked the first byte so nothing buffered is lost.
	codec := newLineCodecWithReader(reader, connection)
	message, err := codec.ReadRegister()
	if err != nil {
		server.log.Error(err, "reject registration", "peer", connection.RemoteAddr())
		return
	}
	if message.Namespace != server.config.Namespace {
		server.log.Error(fmt.Errorf("namespace %q, want %q", message.Namespace, server.config.Namespace),
			"reject registration from another namespace", "parser", message.Parser, "peer", connection.RemoteAddr())
		return
	}
	endpoint := &Endpoint{
		Parser:     message.Parser,
		Namespace:  message.Namespace,
		Priority:   message.Priority,
		CodecPort:  message.CodecPort,
		PeerIP:     peerIP(connection),
		codec:      codec,
		connection: connection,
		results:    newResultRouter(),
	}
	server.registry.Add(endpoint)
	server.publishRegistered()
	server.log.Info("parser registered",
		"parser", endpoint.Parser,
		"priority", endpoint.Priority,
		"codecAddress", endpoint.CodecAddress(),
	)
	defer func() {
		endpoint.results.close()
		server.registry.Remove(endpoint.Key())
		server.publishRegistered()
		server.log.Info("parser unregistered", "parser", endpoint.Parser, "codecAddress", endpoint.CodecAddress())
	}()
	for {
		result, err := codec.ReadResult()
		if err != nil {
			if ctx.Err() == nil {
				server.log.V(1).Info("registration connection ended", "parser", endpoint.Parser, "error", err.Error())
			}
			return
		}
		endpoint.results.deliver(result)
	}
}

func peerIP(connection net.Conn) string {
	if connection == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(connection.RemoteAddr().String())
	if err != nil {
		return connection.RemoteAddr().String()
	}
	return host
}

// bufferedBytes returns what the reader holds, up to the record cap, so a
// dead letter for a frame that never completed its header still carries the
// bytes that did arrive.
func bufferedBytes(reader *bufio.Reader) []byte {
	size := min(reader.Buffered(), serverRecordCapHint)
	if size == 0 {
		return nil
	}
	prefix, err := reader.Peek(size)
	if err != nil {
		return nil
	}
	return append([]byte(nil), prefix...)
}

// serverRecordCapHint bounds what rejectConnection collects; the queue
// truncates to MaxRecordBytes anyway.
const serverRecordCapHint = deadletter.DefaultMaxBytes

func splitParserKey(key string) (string, string, bool) {
	namespace, parser, found := strings.Cut(key, "/")
	return namespace, parser, found
}
