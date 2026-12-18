package eventstream_test

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"

	sdkstream "github.com/aws/smithy-go/eventstream"

	"github.com/stratus-emulator/stratus/internal/eventstream"
)

// The SDK's own decoder reads what Encode writes, CRCs included.
func TestEncodeDecodesWithTheSDKDecoder(t *testing.T) {
	messages := []eventstream.Message{
		eventstream.Event("initial-response", "application/json", []byte(`{}`)),
		eventstream.Event("SubscribeToShardEvent", "application/json", bytes.Repeat([]byte("x"), 70000)),
		eventstream.Exception("ResourceNotFoundException", "application/json", []byte(`{"message":"gone"}`)),
		{Headers: []eventstream.Header{{Name: ":message-type", Value: "event"}}},
	}
	var stream bytes.Buffer
	for _, m := range messages {
		if err := eventstream.Write(&stream, m); err != nil {
			t.Fatal(err)
		}
	}
	dec := sdkstream.NewDecoder()
	for i, want := range messages {
		got, err := dec.Decode(&stream, nil)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("message %d: payload of %d bytes, want %d", i, len(got.Payload), len(want.Payload))
		}
		if len(got.Headers) != len(want.Headers) {
			t.Fatalf("message %d: %d headers, want %d", i, len(got.Headers), len(want.Headers))
		}
		for _, h := range want.Headers {
			v := got.Headers.Get(h.Name)
			if v == nil || v.String() != h.Value {
				t.Fatalf("message %d: header %s = %v, want %q", i, h.Name, v, h.Value)
			}
		}
	}
	if stream.Len() != 0 {
		t.Fatalf("%d bytes left over", stream.Len())
	}
}

// The encoding of a known message is byte for byte what the SDK's encoder
// writes for it.
func TestEncodeMatchesTheSDKEncoder(t *testing.T) {
	ours, err := eventstream.Encode(eventstream.Event("SubscribeToShardEvent", "application/json", []byte(`{"Records":[]}`)))
	if err != nil {
		t.Fatal(err)
	}
	var msg sdkstream.Message
	msg.Headers.Set(":event-type", sdkstream.StringValue("SubscribeToShardEvent"))
	msg.Headers.Set(":content-type", sdkstream.StringValue("application/json"))
	msg.Headers.Set(":message-type", sdkstream.StringValue("event"))
	msg.Payload = []byte(`{"Records":[]}`)
	var theirs bytes.Buffer
	if err := sdkstream.NewEncoder().Encode(&theirs, msg); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ours, theirs.Bytes()) {
		t.Fatalf("encoding differs:\nours   %s\ntheirs %s", hex.EncodeToString(ours), hex.EncodeToString(theirs.Bytes()))
	}
}

// A corrupted byte fails the SDK's CRC check.
func TestCorruptionFailsTheCRC(t *testing.T) {
	b, err := eventstream.Encode(eventstream.Event("e", "application/json", []byte(`{"a":1}`)))
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-6] ^= 0xff
	if _, err := sdkstream.NewDecoder().Decode(bytes.NewReader(b), nil); err == nil {
		t.Fatal("a corrupted message decoded")
	}
}

func TestEncodeRefusesTooLargePayload(t *testing.T) {
	_, err := eventstream.Encode(eventstream.Message{Payload: make([]byte, eventstream.MaxPayload+1)})
	if !errors.Is(err, eventstream.ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
}
