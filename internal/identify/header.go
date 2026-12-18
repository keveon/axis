package identify

import (
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	"github.com/keveon/axis/internal/apis/v1alpha1"
)

// ErrIncompleteHeader reports that the payload does not yet cover every
// declared header field. It is a signal to wait for more bytes, not a
// mismatch.
var ErrIncompleteHeader = errors.New("frame header needs more payload bytes")

// ErrInvalidHeaderBytes reports that a field's bytes cannot be rendered with
// its declared encoding, for example a BCD field containing a hex digit above
// 9. The frame does not belong to any Parser of this Protocol as declared.
var ErrInvalidHeaderBytes = errors.New("frame header bytes do not match the declared encoding")

// compiledHeaderField is a header field with its layout resolved.
type compiledHeaderField struct {
	field  v1alpha1.HeaderField
	order  int
	offset int
	length int
}

// CompiledHeader is the immutable, validated form of Protocol.spec.header.
// The core process builds it once per Protocol and reuses it for every
// connection.
type CompiledHeader struct {
	fields []compiledHeaderField
	// size is the total number of frame bytes the header covers, that is
	// max(offset+length) across fields.
	size int
}

// CompileHeader validates the header declaration of a Protocol.
func CompileHeader(protocol *v1alpha1.Protocol) (*CompiledHeader, error) {
	if protocol == nil {
		return nil, fmt.Errorf("protocol is nil")
	}
	if len(protocol.Spec.Header) == 0 {
		return nil, fmt.Errorf("protocol %s/%s: header must declare at least one field", protocol.Namespace, protocol.Name)
	}

	bufferSize := int(BufferSize(protocol))
	compiled := &CompiledHeader{fields: make([]compiledHeaderField, 0, len(protocol.Spec.Header))}
	names := make(map[string]struct{}, len(protocol.Spec.Header))
	for index := range protocol.Spec.Header {
		field := protocol.Spec.Header[index]
		if _, duplicate := names[field.Name]; duplicate {
			return nil, fmt.Errorf("protocol %s/%s: header field %d: duplicate name %q", protocol.Namespace, protocol.Name, index, field.Name)
		}
		names[field.Name] = struct{}{}

		switch field.Encoding {
		case v1alpha1.HeaderFieldEncodingBCD, v1alpha1.HeaderFieldEncodingHex, v1alpha1.HeaderFieldEncodingASCII:
		case "":
			field.Encoding = v1alpha1.HeaderFieldEncodingBCD
		default:
			return nil, fmt.Errorf("protocol %s/%s: header field %s: unknown encoding %q", protocol.Namespace, protocol.Name, field.Name, field.Encoding)
		}

		end := int(field.Offset) + int(field.Length)
		if end > bufferSize {
			return nil, fmt.Errorf("protocol %s/%s: header field %s: offset %d + length %d exceeds bufferSize %d",
				protocol.Namespace, protocol.Name, field.Name, field.Offset, field.Length, bufferSize)
		}
		if end > compiled.size {
			compiled.size = end
		}
		compiled.fields = append(compiled.fields, compiledHeaderField{
			field:  field,
			order:  index,
			offset: int(field.Offset),
			length: int(field.Length),
		})
	}

	// Fields must not overlap: two fields claiming the same byte make the
	// parsed map ambiguous. Check on a copy sorted by offset so the
	// declaration order of compiled.fields stays stable.
	sorted := make([]compiledHeaderField, len(compiled.fields))
	copy(sorted, compiled.fields)
	sort.SliceStable(sorted, func(left int, right int) bool {
		return sorted[left].offset < sorted[right].offset
	})
	for index := 1; index < len(sorted); index++ {
		previous := sorted[index-1]
		current := sorted[index]
		if current.offset < previous.offset+previous.length {
			return nil, fmt.Errorf("protocol %s/%s: header fields %s and %s overlap",
				protocol.Namespace, protocol.Name, previous.field.Name, current.field.Name)
		}
	}
	return compiled, nil
}

// Size returns the number of frame bytes the header covers.
func (header *CompiledHeader) Size() int {
	if header == nil {
		return 0
	}
	return header.size
}

// Fields lists the declared field names in declaration order.
func (header *CompiledHeader) Fields() []string {
	if header == nil {
		return nil
	}
	names := make([]string, len(header.fields))
	for index := range header.fields {
		names[index] = header.fields[index].field.Name
	}
	return names
}

// Parse renders every declared field from payload. It returns
// ErrIncompleteHeader when payload does not yet cover the whole header; the
// caller should wait for more bytes rather than treat the frame as a
// mismatch. It returns ErrInvalidHeaderBytes when a field's bytes cannot be
// rendered with its declared encoding.
func (header *CompiledHeader) Parse(payload []byte) (map[string]string, error) {
	if header == nil || len(header.fields) == 0 {
		return map[string]string{}, nil
	}
	if len(payload) < header.size {
		return nil, ErrIncompleteHeader
	}
	fields := make(map[string]string, len(header.fields))
	for index := range header.fields {
		compiled := &header.fields[index]
		raw := payload[compiled.offset : compiled.offset+compiled.length]
		rendered, err := renderHeaderField(raw, compiled.field.Encoding)
		if err != nil {
			return nil, fmt.Errorf("%w: field %s: %w", ErrInvalidHeaderBytes, compiled.field.Name, err)
		}
		fields[compiled.field.Name] = rendered
	}
	return fields, nil
}

func renderHeaderField(raw []byte, encoding v1alpha1.HeaderFieldEncoding) (string, error) {
	switch encoding {
	case v1alpha1.HeaderFieldEncodingBCD:
		return renderBCD(raw)
	case v1alpha1.HeaderFieldEncodingHex:
		return hex.EncodeToString(raw), nil
	case v1alpha1.HeaderFieldEncodingASCII:
		return string(raw), nil
	case "":
		return renderBCD(raw)
	default:
		return "", fmt.Errorf("unknown encoding %q", encoding)
	}
}

// renderBCD renders each nibble as one decimal digit. SL651 uses BCD for the
// station address, password, function code and body length.
func renderBCD(raw []byte) (string, error) {
	digits := make([]byte, 0, len(raw)*2)
	for _, value := range raw {
		high := value >> 4
		low := value & 0x0F
		if high > 9 || low > 9 {
			return "", fmt.Errorf("byte 0x%02X is not BCD", value)
		}
		digits = append(digits, '0'+high, '0'+low)
	}
	return string(digits), nil
}
