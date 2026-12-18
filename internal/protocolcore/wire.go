// Package protocolcore implements the Protocol core process: it pre-parses
// the frame header, asks the registered Parsers' Detectors, hands the device
// connection to the winning Codec and records dead letters when no Parser
// claims a frame.
//
// The core process is generic. It contains no protocol-specific parsing: the
// header layout and Detector parameters come from the Protocol object, and
// everything about the body belongs to the Parsers.
package protocolcore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

// Message types exchanged on a registration connection. Every message is one
// JSON object on one line, terminated by '\n'.
const (
	MessageTypeRegister     = "register"
	MessageTypeDetect       = "detect"
	MessageTypeDetectResult = "detectResult"
)

// RegisterMessage is the first message a Parser sends on its registration
// connection. The connection's peer IP plus CodecPort is the Codec address.
type RegisterMessage struct {
	Type      string `json:"type"`
	Parser    string `json:"parser"`
	Namespace string `json:"namespace"`
	Priority  int32  `json:"priority"`
	CodecPort int32  `json:"codecPort"`
}

// DetectMessage asks a Detector whether the frame belongs to its Parser.
type DetectMessage struct {
	Type   string            `json:"type"`
	ID     string            `json:"id"`
	Fields map[string]string `json:"fields"`
	Frame  string            `json:"frame"`
}

// DetectResultMessage is a Detector's answer. ID echoes the request.
type DetectResultMessage struct {
	Type  string `json:"type"`
	ID    string `json:"id"`
	Claim bool   `json:"claim"`
}

// ErrMalformedMessage reports a line that is not a valid wire message.
type ErrMalformedMessage struct {
	Line   string
	Reason string
}

func (err *ErrMalformedMessage) Error() string {
	return fmt.Sprintf("malformed protocol message: %s", err.Reason)
}

// Validate checks a register message before it enters the registry.
func (message *RegisterMessage) Validate() error {
	if message.Type != MessageTypeRegister {
		return fmt.Errorf("type %q, want %q", message.Type, MessageTypeRegister)
	}
	if message.Parser == "" {
		return fmt.Errorf("parser is empty")
	}
	if message.Namespace == "" {
		return fmt.Errorf("namespace is empty")
	}
	if message.Priority < 0 {
		return fmt.Errorf("priority %d is negative", message.Priority)
	}
	if message.CodecPort < 1 || message.CodecPort > 65535 {
		return fmt.Errorf("codecPort %d is out of range", message.CodecPort)
	}
	return nil
}

// lineCodec reads and writes newline-delimited JSON messages. Writes are
// serialized because the Detector round writes to every registration at
// once while a reader goroutine may be reading from the same connection.
type lineCodec struct {
	reader *bufio.Reader
	writer *bufio.Writer
	write  sync.Mutex
}

func newLineCodec(connection io.ReadWriter) *lineCodec {
	return &lineCodec{
		reader: bufio.NewReaderSize(connection, 64*1024),
		writer: bufio.NewWriterSize(connection, 64*1024),
	}
}

// newLineCodecWithReader builds the codec on a reader the caller already
// peeked through, so bytes it buffered are not lost. The writer is new.
func newLineCodecWithReader(reader *bufio.Reader, connection io.Writer) *lineCodec {
	return &lineCodec{
		reader: reader,
		writer: bufio.NewWriterSize(connection, 64*1024),
	}
}

// maxLineBytes bounds one wire message. A detect request carries at most
// detector.maxFrameBytes (≤ 4096) of Base64 plus the parsed header fields;
// 64 KiB leaves ample room without letting a peer force unbounded memory.
const maxLineBytes = 64 * 1024

// ReadRegister reads the first line and parses it as a register message.
func (codec *lineCodec) ReadRegister() (*RegisterMessage, error) {
	line, err := codec.readLine()
	if err != nil {
		return nil, err
	}
	var message RegisterMessage
	if err := json.Unmarshal(line, &message); err != nil {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: "invalid JSON"}
	}
	if err := message.Validate(); err != nil {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: err.Error()}
	}
	return &message, nil
}

// ReadDetect reads a detect request. The core process never reads it; it
// exists for Parser implementations and tests built on this package.
func (codec *lineCodec) ReadDetect() (*DetectMessage, error) {
	line, err := codec.readLine()
	if err != nil {
		return nil, err
	}
	var message DetectMessage
	if err := json.Unmarshal(line, &message); err != nil {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: "invalid JSON"}
	}
	if message.Type != MessageTypeDetect {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: fmt.Sprintf("type %q, want %q", message.Type, MessageTypeDetect)}
	}
	return &message, nil
}

// ReadResult reads a detectResult line.
func (codec *lineCodec) ReadResult() (*DetectResultMessage, error) {
	line, err := codec.readLine()
	if err != nil {
		return nil, err
	}
	var message DetectResultMessage
	if err := json.Unmarshal(line, &message); err != nil {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: "invalid JSON"}
	}
	if message.Type != MessageTypeDetectResult {
		return nil, &ErrMalformedMessage{Line: string(line), Reason: fmt.Sprintf("type %q, want %q", message.Type, MessageTypeDetectResult)}
	}
	return &message, nil
}

func (codec *lineCodec) readLine() ([]byte, error) {
	var buffer []byte
	for {
		chunk, err := codec.reader.ReadSlice('\n')
		// ReadSlice returns ErrBufferFull when the line exceeds the buffer;
		// accumulate and keep reading until the newline finally arrives.
		if err == bufio.ErrBufferFull {
			buffer = append(buffer, chunk...)
			if len(buffer) > maxLineBytes {
				return nil, fmt.Errorf("wire message exceeds %d bytes", maxLineBytes)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		buffer = append(buffer, chunk...)
		if len(buffer) > maxLineBytes {
			return nil, fmt.Errorf("wire message exceeds %d bytes", maxLineBytes)
		}
		return bytesTrimNewline(buffer), nil
	}
}

// WriteDetect writes one detect request.
func (codec *lineCodec) WriteDetect(message *DetectMessage) error {
	message.Type = MessageTypeDetect
	return codec.writeLine(message)
}

// WriteRegister writes one register message. The core process never sends
// it; it exists for Parser implementations and tests built on this package.
func (codec *lineCodec) WriteRegister(message *RegisterMessage) error {
	message.Type = MessageTypeRegister
	return codec.writeLine(message)
}

// WriteResult writes one detectResult. The core process never sends it; it
// exists for Parser implementations and tests.
func (codec *lineCodec) WriteResult(message *DetectResultMessage) error {
	message.Type = MessageTypeDetectResult
	return codec.writeLine(message)
}

func (codec *lineCodec) writeLine(message any) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode wire message: %w", err)
	}
	codec.write.Lock()
	defer codec.write.Unlock()
	if _, err := codec.writer.Write(payload); err != nil {
		return fmt.Errorf("write wire message: %w", err)
	}
	if err := codec.writer.WriteByte('\n'); err != nil {
		return fmt.Errorf("write wire message terminator: %w", err)
	}
	return codec.writer.Flush()
}

func bytesTrimNewline(line []byte) []byte {
	return bytes.TrimRight(line, "\r\n")
}
