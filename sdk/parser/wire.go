package parser

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

// Message types exchanged on the registration connection. Every message is
// one JSON object on one line, terminated by '\n'.
const (
	// MessageTypeRegister is the first message a Parser sends.
	MessageTypeRegister = "register"
	// MessageTypeDetect is the core process's question.
	MessageTypeDetect = "detect"
	// MessageTypeDetectResult is the Parser's answer.
	MessageTypeDetectResult = "detectResult"
)

// RegisterMessage registers a Parser Pod with the core process of its
// Protocol. The connection's peer IP plus CodecPort is the Codec address.
type RegisterMessage struct {
	Type      string `json:"type"`
	Parser    string `json:"parser"`
	Namespace string `json:"namespace"`
	Priority  int32  `json:"priority"`
	CodecPort int32  `json:"codecPort"`
}

// DetectMessage asks the Detector whether the frame belongs to this Parser.
type DetectMessage struct {
	Type   string            `json:"type"`
	ID     string            `json:"id"`
	Fields map[string]string `json:"fields"`
	Frame  string            `json:"frame"`
}

// DetectResultMessage answers a DetectMessage. ID must echo the request.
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

// maxLineBytes bounds one wire message. A detect request carries at most
// detector.maxFrameBytes of Base64 plus the parsed header fields.
const maxLineBytes = 64 * 1024

// Registration is the Parser side of the registration connection: it sends
// the register message and then exchanges detect requests and results. It
// is safe for one reader and one writer at a time; WriteResult serializes
// concurrent writers.
type Registration struct {
	reader *bufio.Reader
	writer *bufio.Writer
	write  sync.Mutex
}

// NewRegistration wraps the connection to AXIS_CORE_ADDRESS. Call
// SendRegister before anything else.
func NewRegistration(connection io.ReadWriter) *Registration {
	return &Registration{
		reader: bufio.NewReaderSize(connection, maxLineBytes),
		writer: bufio.NewWriterSize(connection, maxLineBytes),
	}
}

// SendRegister sends the register message. The core process does not
// answer it; the connection staying open is what keeps the Parser
// registered.
func (registration *Registration) SendRegister(message RegisterMessage) error {
	if message.Parser == "" {
		return errors.New("register: parser is empty")
	}
	if message.Namespace == "" {
		return errors.New("register: namespace is empty")
	}
	if message.CodecPort < 1 || message.CodecPort > 65535 {
		return fmt.Errorf("register: codecPort %d is out of range", message.CodecPort)
	}
	message.Type = MessageTypeRegister
	return registration.writeLine(message)
}

// ReadDetect blocks until the next detect request arrives. It returns an
// error when the connection ends; the Parser must reconnect and register
// again.
func (registration *Registration) ReadDetect() (*DetectMessage, error) {
	line, err := registration.readLine()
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

// WriteResult answers a detect request. Answer within
// Protocol.spec.detector.timeout; a late answer counts as not claiming.
func (registration *Registration) WriteResult(message DetectResultMessage) error {
	message.Type = MessageTypeDetectResult
	return registration.writeLine(message)
}

func (registration *Registration) readLine() ([]byte, error) {
	var buffer []byte
	for {
		chunk, err := registration.reader.ReadSlice('\n')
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
		return bytes.TrimRight(buffer, "\r\n"), nil
	}
}

func (registration *Registration) writeLine(message any) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode wire message: %w", err)
	}
	registration.write.Lock()
	defer registration.write.Unlock()
	if _, err := registration.writer.Write(payload); err != nil {
		return fmt.Errorf("write wire message: %w", err)
	}
	if err := registration.writer.WriteByte('\n'); err != nil {
		return fmt.Errorf("write wire message terminator: %w", err)
	}
	return registration.writer.Flush()
}
