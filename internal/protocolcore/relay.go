package protocolcore

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"
)

// HalfCloseCloser is a TCP connection that can signal EOF in one direction.
type HalfCloseCloser interface {
	CloseWrite() error
}

// ErrParserClosedMidStream is returned by Relay when the Codec closed its
// side while the device was still sending.
var ErrParserClosedMidStream = errors.New("parser closed the connection mid-stream")

// AfterParserClosed describes what the device sent after the Codec went away.
type AfterParserClosed struct {
	// Bytes were read from the device after the Codec closed, up to the
	// dead-letter record limit.
	Bytes []byte
	// Total is the number of bytes received from the device so far.
	Total int
}

// Relay copies bytes between the device and the Codec in both directions
// with half-close semantics: an EOF in one direction is propagated as
// CloseWrite on the other side, and the opposite direction keeps copying
// until it also ends.
//
// deviceReader is the buffered reader the frame was peeked through; it holds
// the bytes the device already sent, so the first write to the Codec is
// those bytes followed by whatever the device sends next. If the Codec
// closes before the device does, Relay returns ErrParserClosedMidStream
// after draining up to maxRecord bytes from the device so the dead letter
// can carry them. idleTimeout applies to the whole connection: it ends when
// no bytes moved in either direction for that long.
func Relay(
	ctx context.Context,
	device net.Conn,
	deviceReader *bufio.Reader,
	codec net.Conn,
	idleTimeout time.Duration,
	maxRecord int,
) (*AfterParserClosed, error) {
	relay := &connectionRelay{
		device:       device,
		deviceReader: deviceReader,
		codec:        codec,
		maxRecord:    maxRecord,
	}
	return relay.run(ctx, idleTimeout)
}

type connectionRelay struct {
	device       net.Conn
	deviceReader *bufio.Reader
	codec        net.Conn
	maxRecord    int

	deviceToCodecTotal atomic.Int64
	lastActivity       atomic.Int64
	// deviceFinished is set when the device→Codec direction ended.
	deviceFinished atomic.Bool
	// codecEndedFirst is set when the Codec→device direction ended before
	// the device→Codec direction did.
	codecEndedFirst atomic.Bool
	// codecClosedEarly is set when a write to the Codec failed while the
	// device was still sending: the ParserClosedMidStream case.
	codecClosedEarly atomic.Bool
}

func (relay *connectionRelay) run(ctx context.Context, idleTimeout time.Duration) (*AfterParserClosed, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	deviceDone := make(chan error, 1)
	codecDone := make(chan error, 1)
	go func() { deviceDone <- relay.copyDeviceToCodec(ctx) }()
	go func() { codecDone <- relay.copyCodecToDevice(ctx) }()
	go relay.watchIdle(ctx, idleTimeout)

	var firstErr error
	note := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for finished := 0; finished < 2; finished++ {
		select {
		case <-ctx.Done():
			relay.closeBoth()
			return nil, ctx.Err()
		case err := <-deviceDone:
			// The device finished sending. Tell the Codec so it sees EOF,
			// can finish parsing and answer; Codec→device keeps copying.
			relay.closeWrite(relay.codec)
			deviceDone = nil
			note(err)
		case err := <-codecDone:
			// The Codec finished writing. Tell the device and stop
			// accepting writes to the Codec. If the device still sends,
			// its direction fails on the closed socket and the connection
			// becomes a ParserClosedMidStream dead letter.
			relay.closeWrite(relay.device)
			_ = relay.codec.Close()
			codecDone = nil
			note(err)
		}
	}

	if relay.codecClosedEarly.Load() {
		afterClose := &AfterParserClosed{
			Bytes: relay.drainDevice(),
			Total: int(relay.deviceToCodecTotal.Load()),
		}
		relay.closeBoth()
		return afterClose, ErrParserClosedMidStream
	}
	relay.closeBoth()
	return nil, ignoreClosed(firstErr)
}

// watchIdle closes both connections when nothing moved in either direction
// for idleTimeout. The connection is already handed to a Parser, so this is
// not a dead letter.
func (relay *connectionRelay) watchIdle(ctx context.Context, idleTimeout time.Duration) {
	relay.lastActivity.Store(time.Now().UnixNano())
	if idleTimeout <= 0 {
		return
	}
	ticker := time.NewTicker(max(idleTimeout/4, 10*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			idle := time.Since(time.Unix(0, relay.lastActivity.Load()))
			if idle >= idleTimeout {
				// Closing both sockets ends both copy directions with a
				// closed-connection error, which run() treats as a normal
				// end of an already handed-over connection.
				relay.closeBoth()
				return
			}
		}
	}
}

func (relay *connectionRelay) closeWrite(connection net.Conn) {
	if closer, ok := connection.(HalfCloseCloser); ok {
		_ = closer.CloseWrite()
	} else {
		_ = connection.Close()
	}
}

func (relay *connectionRelay) copyDeviceToCodec(ctx context.Context) error {
	defer relay.deviceFinished.Store(true)
	buffer := make([]byte, 32*1024)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		count, err := relay.deviceReader.Read(buffer)
		if count > 0 {
			relay.deviceToCodecTotal.Add(int64(count))
			relay.lastActivity.Store(time.Now().UnixNano())
			if _, writeErr := relay.codec.Write(buffer[:count]); writeErr != nil {
				if relay.codecEndedFirst.Load() {
					// The Codec closed and the device is still sending:
					// the ParserClosedMidStream case.
					relay.codecClosedEarly.Store(true)
				}
				return fmt.Errorf("write to codec: %w", writeErr)
			}
		}
		if err != nil {
			return relay.readEnd(err)
		}
	}
}

func (relay *connectionRelay) copyCodecToDevice(ctx context.Context) error {
	defer func() {
		if !relay.deviceFinished.Load() {
			relay.codecEndedFirst.Store(true)
		}
	}()
	buffer := make([]byte, 32*1024)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		count, err := relay.codec.Read(buffer)
		if count > 0 {
			relay.lastActivity.Store(time.Now().UnixNano())
			if _, writeErr := relay.device.Write(buffer[:count]); writeErr != nil {
				return fmt.Errorf("write to device: %w", writeErr)
			}
		}
		if err != nil {
			return relay.readEnd(err)
		}
	}
}

// readEnd translates the end of one direction. EOF and reset are normal
// ends; the other direction decides whether the connection as a whole ended
// normally or with the Codec closing early.
func (relay *connectionRelay) readEnd(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) {
		return nil
	}
	return err
}

// drainDevice reads what the device still sends after the Codec closed, up
// to the dead-letter record limit, within a short window so a device that
// keeps streaming cannot stall the dead letter.
func (relay *connectionRelay) drainDevice() []byte {
	collected := make([]byte, 0, min(relay.maxRecord, 1024))
	buffer := make([]byte, 4096)
	_ = relay.device.SetReadDeadline(time.Now().Add(drainWindow))
	for len(collected) < relay.maxRecord {
		count, err := relay.deviceReader.Read(buffer)
		if count > 0 {
			room := relay.maxRecord - len(collected)
			collected = append(collected, buffer[:min(count, room)]...)
			relay.deviceToCodecTotal.Add(int64(count))
		}
		if err != nil {
			break
		}
	}
	return collected
}

// drainWindow bounds how long the core process waits for late device bytes
// after the Codec closed, so the dead letter is written promptly.
const drainWindow = 500 * time.Millisecond

func (relay *connectionRelay) closeBoth() {
	if closer, ok := relay.device.(HalfCloseCloser); ok {
		_ = closer.CloseWrite()
	}
	_ = relay.device.Close()
	_ = relay.codec.Close()
}

func ignoreClosed(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// datagramLengthPrefix is the size of the big-endian length the Receiver
// puts in front of every UDP datagram it forwards over TCP.
const datagramLengthPrefix = 4

// readDatagram reads one length-prefixed datagram from the stream the
// Receiver (or Dispatcher) forwards UDP datagrams on.
func readDatagram(reader io.Reader, limit int) ([]byte, error) {
	var prefix [datagramLengthPrefix]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return nil, fmt.Errorf("read datagram length: %w", err)
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 {
		return nil, fmt.Errorf("datagram length is 0")
	}
	if int(length) > limit {
		return nil, fmt.Errorf("%w: datagram %d bytes, buffer %d", ErrHeaderOverflow, length, limit)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, fmt.Errorf("read datagram: %w", err)
	}
	return payload, nil
}

// writeDatagram writes the length prefix and the payload exactly as the
// device sent them, so the Codec sees the framing its Parser expects.
func writeDatagram(writer io.Writer, payload []byte) error {
	var prefix [datagramLengthPrefix]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(payload)))
	if _, err := writer.Write(prefix[:]); err != nil {
		return err
	}
	_, err := writer.Write(payload)
	return err
}
