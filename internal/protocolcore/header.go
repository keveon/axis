package protocolcore

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/keveon/axis/internal/identify"
)

// ReceiverHeaderMagic opens every device connection the Dispatcher hands
// over to the core process (design 3.3).
var ReceiverHeaderMagic = []byte("AXIS")

const (
	receiverHeaderVersion = 1
	// receiverHeaderFixed is magic + version + length.
	receiverHeaderFixed = len("AXIS") + 1 + 4
	// receiverHeaderMaxJSON bounds the JSON part so a corrupt length cannot
	// make the core process allocate unbounded memory.
	receiverHeaderMaxJSON = 64 * 1024
)

// ReceiverHeader is the JSON object the Receiver writes in mode (b). The
// Dispatcher forwards it unchanged; the core process consumes it and keeps
// the fields for dead letters.
type ReceiverHeader struct {
	Receiver   string `json:"receiver"`
	Namespace  string `json:"namespace"`
	Transport  string `json:"transport"`
	RemoteAddr string `json:"remoteAddr"`
	ReceivedAt string `json:"receivedAt"`
}

// ErrBadReceiverHeader reports a connection that opened with the AXIS magic
// but whose header is malformed. Like the Dispatcher, the core process
// closes such a connection without a dead letter: the sender cannot be
// identified.
var ErrBadReceiverHeader = errors.New("malformed Receiver header")

// ErrHeaderOverflow reports a frame whose prefix exceeded the buffer cap
// while the core process was waiting for the declared header to arrive.
var ErrHeaderOverflow = errors.New("frame exceeds buffer size while waiting for header")

// ErrHeaderTimeout reports that the declared header did not arrive in time.
var ErrHeaderTimeout = errors.New("frame header did not arrive before the timeout")

// ConnectionMode says how the device connection reached the core process.
type ConnectionMode int

const (
	// ModeDirect is mode (a): a Receiver with protocolRef forwards the raw
	// stream, no header.
	ModeDirect ConnectionMode = iota
	// ModeViaDispatcher is mode (b): the Dispatcher prepended the Receiver
	// header.
	ModeViaDispatcher
)

// preParsedFrame is what the core process knows about a connection once the
// header has been peeked.
type preParsedFrame struct {
	// Mode tells whether a Receiver header was consumed.
	Mode ConnectionMode
	// Receiver holds the consumed header's fields (ModeViaDispatcher only).
	Receiver ReceiverHeader
	// Fields are the header fields rendered per Protocol.spec.header.
	Fields map[string]string
	// Prefix is the raw frame prefix, at most detector.maxFrameBytes long.
	Prefix []byte
}

// peekFrame waits until the declared header bytes are available, peeks them
// without consuming, renders the fields and returns the prefix to hand to
// Detectors. Nothing is read from the connection except the Receiver header
// in mode (b), which never reaches a Parser anyway. Every byte the device
// sent stays in the reader for the Codec.
//
// The reader's buffer is the Protocol's bufferSize (see newFrameReader), so
// a header of up to bufferSize bytes can be peeked and the core process
// never retains more than that for one connection while waiting; the kernel
// socket buffer holds the rest until the Codec reads. A header larger than
// the buffer is a configuration error the Operator reports as HeaderValid,
// and peekFrame rejects it with ErrHeaderOverflow.
func peekFrame(
	ctx context.Context,
	connection net.Conn,
	reader *bufio.Reader,
	header *identify.CompiledHeader,
	maxFrameBytes int,
	timeout time.Duration,
) (*preParsedFrame, error) {
	headerSize := header.Size()
	if headerSize > reader.Size() {
		return nil, fmt.Errorf("%w: header %d bytes, buffer %d", ErrHeaderOverflow, headerSize, reader.Size())
	}
	deadline := time.Now().Add(timeout)
	setReadDeadline(connection, deadline)

	frame := &preParsedFrame{}
	if err := waitFor(ctx, reader, len(ReceiverHeaderMagic)); err != nil {
		return nil, err
	}
	first, err := reader.Peek(len(ReceiverHeaderMagic))
	if err != nil {
		return nil, err
	}
	if string(first) == string(ReceiverHeaderMagic) {
		receiverHeader, err := consumeReceiverHeader(reader)
		if err != nil {
			return nil, err
		}
		frame.Mode = ModeViaDispatcher
		frame.Receiver = *receiverHeader
	}

	if err := waitFor(ctx, reader, headerSize); err != nil {
		return nil, err
	}
	buffered, err := reader.Peek(headerSize)
	if err != nil {
		return nil, err
	}
	fields, err := header.Parse(buffered)
	if err != nil {
		return nil, err
	}
	frame.Fields = fields

	// Peek as much of the frame prefix as is already buffered, up to
	// maxFrameBytes, without waiting for more: Detectors answer within their
	// timeout, and the rest of the frame belongs to the Codec.
	peekSize := min(maxFrameBytes, reader.Buffered())
	prefix, err := reader.Peek(peekSize)
	if err != nil {
		return nil, err
	}
	frame.Prefix = append([]byte(nil), prefix...)
	return frame, nil
}

// newFrameReader returns the buffered reader a connection is pre-parsed
// through. Its buffer is the Protocol's bufferSize: the most the core
// process retains for one connection during pre-parsing.
func newFrameReader(connection io.Reader, bufferCap int) *bufio.Reader {
	if bufferCap < minFrameBuffer {
		bufferCap = minFrameBuffer
	}
	return bufio.NewReaderSize(connection, bufferCap)
}

// minFrameBuffer is the smallest reader buffer pre-parsing accepts, so a
// tiny bufferSize still leaves room for the Receiver header.
const minFrameBuffer = 64

// waitFor blocks until at least size bytes are buffered, the read deadline
// passes or the peer closes. Asking Peek for one byte more than is already
// buffered is what makes it read from the socket: Peek(1) returns at once
// while anything is buffered and would spin.
func waitFor(ctx context.Context, reader *bufio.Reader, size int) error {
	for reader.Buffered() < size {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := reader.Peek(min(reader.Buffered()+1, size)); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				return ErrHeaderTimeout
			}
			return err
		}
	}
	return nil
}

// consumeReceiverHeader reads magic + version + length + json from the
// connection. These bytes are consumed: they must never reach a Parser.
func consumeReceiverHeader(reader *bufio.Reader) (*ReceiverHeader, error) {
	fixed := make([]byte, receiverHeaderFixed)
	if _, err := io.ReadFull(reader, fixed); err != nil {
		return nil, fmt.Errorf("%w: read fixed part: %v", ErrBadReceiverHeader, err)
	}
	if string(fixed[:len(ReceiverHeaderMagic)]) != string(ReceiverHeaderMagic) {
		return nil, fmt.Errorf("%w: magic %q", ErrBadReceiverHeader, fixed[:len(ReceiverHeaderMagic)])
	}
	if fixed[len(ReceiverHeaderMagic)] != receiverHeaderVersion {
		return nil, fmt.Errorf("%w: version %d", ErrBadReceiverHeader, fixed[len(ReceiverHeaderMagic)])
	}
	length := binary.BigEndian.Uint32(fixed[len(ReceiverHeaderMagic)+1:])
	if length > receiverHeaderMaxJSON {
		return nil, fmt.Errorf("%w: json length %d", ErrBadReceiverHeader, length)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, fmt.Errorf("%w: read json: %v", ErrBadReceiverHeader, err)
	}
	var header ReceiverHeader
	if err := json.Unmarshal(payload, &header); err != nil {
		return nil, fmt.Errorf("%w: invalid json: %v", ErrBadReceiverHeader, err)
	}
	return &header, nil
}

// setReadDeadline arms the connection's read deadline so a blocking Peek
// cannot wait beyond the remaining time. net.Conn deadlines are the only
// way to interrupt a blocked Read; ctx alone does not reach it.
func setReadDeadline(connection net.Conn, deadline time.Time) {
	if connection != nil {
		_ = connection.SetReadDeadline(deadline)
	}
}
