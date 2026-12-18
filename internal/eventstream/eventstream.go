// Package eventstream writes messages in the binary framing of the AWS event
// stream encoding (application/vnd.amazon.eventstream), which the AWS SDKs
// read from operations that stream their output, such as Kinesis
// SubscribeToShard.
//
// A message is a 12-byte prelude (total length, headers length, CRC32 of the
// two), the headers, the payload and a CRC32 of everything before it. Only
// string headers are written: they are all an event, an exception or an error
// carries.
package eventstream

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// ContentType is the media type of an event stream body.
const ContentType = "application/vnd.amazon.eventstream"

// The header names the AWS protocols use.
const (
	MessageTypeHeader   = ":message-type"
	EventTypeHeader     = ":event-type"
	ExceptionTypeHeader = ":exception-type"
	ErrorCodeHeader     = ":error-code"
	ErrorMessageHeader  = ":error-message"
	ContentTypeHeader   = ":content-type"
)

const (
	preludeLen = 12 // total length, headers length, prelude CRC
	crcLen     = 4

	// MaxPayload is the largest payload a message may carry: the AWS SDKs
	// refuse messages above 16 MiB.
	MaxPayload = 16 << 20

	headerTypeString = 7
)

// Header is one string header of a message.
type Header struct {
	Name  string
	Value string
}

// Message is one event stream message.
type Message struct {
	Headers []Header
	Payload []byte
}

// ErrTooLarge is returned for a message the SDKs would refuse.
var ErrTooLarge = errors.New("eventstream: message too large")

// Encode returns the message in its binary framing.
func Encode(m Message) ([]byte, error) {
	headersLen := 0
	for _, h := range m.Headers {
		if len(h.Name) == 0 || len(h.Name) > 255 || len(h.Value) > 1<<15-1 {
			return nil, errors.New("eventstream: header " + h.Name + " is out of bounds")
		}
		headersLen += 1 + len(h.Name) + 1 + 2 + len(h.Value)
	}
	if len(m.Payload) > MaxPayload {
		return nil, ErrTooLarge
	}
	total := preludeLen + headersLen + len(m.Payload) + crcLen
	buf := make([]byte, 0, total)
	buf = binary.BigEndian.AppendUint32(buf, uint32(total))
	buf = binary.BigEndian.AppendUint32(buf, uint32(headersLen))
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf[:8]))
	for _, h := range m.Headers {
		buf = append(buf, byte(len(h.Name)))
		buf = append(buf, h.Name...)
		buf = append(buf, headerTypeString)
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(h.Value)))
		buf = append(buf, h.Value...)
	}
	buf = append(buf, m.Payload...)
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
	return buf, nil
}

// Write encodes the message to w in one write.
func Write(w io.Writer, m Message) error {
	b, err := Encode(m)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// Event is a message of :message-type event.
func Event(eventType, contentType string, payload []byte) Message {
	return Message{
		Headers: []Header{
			{EventTypeHeader, eventType},
			{ContentTypeHeader, contentType},
			{MessageTypeHeader, "event"},
		},
		Payload: payload,
	}
}

// Exception is a message of :message-type exception: a modelled error of the
// operation, named by exceptionType, with its body as payload.
func Exception(exceptionType, contentType string, payload []byte) Message {
	return Message{
		Headers: []Header{
			{ExceptionTypeHeader, exceptionType},
			{ContentTypeHeader, contentType},
			{MessageTypeHeader, "exception"},
		},
		Payload: payload,
	}
}
