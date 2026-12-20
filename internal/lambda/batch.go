package lambda

import (
	"bytes"
	"encoding/json"
)

// recordsEvent is the event of an event source mapping, {"Records":[...]},
// built from records that are JSON already.
func recordsEvent(records []json.RawMessage) []byte {
	var b bytes.Buffer
	b.Grow(recordsEventSize(records))
	b.WriteString(`{"Records":[`)
	for i, r := range records {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(r)
	}
	b.WriteString(`]}`)
	return b.Bytes()
}

func recordsEventSize(records []json.RawMessage) int {
	size := len(`{"Records":[]}`)
	for i, r := range records {
		if i > 0 {
			size++
		}
		size += len(r)
	}
	return size
}

// payloadChunks cuts the records of a batch, in order, into runs whose
// events each fit the limit: Lambda sends the records of a batch in one
// call only up to the payload limit of a synchronous invocation. It returns
// the end of each run. A record that is over the limit alone is a run of
// its own.
func payloadChunks(records []json.RawMessage, limit int) []int {
	var ends []int
	start, size := 0, len(`{"Records":[]}`)
	for i, r := range records {
		add := len(r)
		if i > start {
			add++
		}
		if i > start && size+add > limit {
			ends = append(ends, i)
			start, size, add = i, len(`{"Records":[]}`), len(r)
		}
		size += add
	}
	if len(records) > start {
		ends = append(ends, len(records))
	}
	return ends
}

// marshalRecord renders one record of an event; the records are plain
// values, which always marshal.
func marshalRecord(record any) json.RawMessage {
	raw, _ := json.Marshal(record)
	return raw
}
