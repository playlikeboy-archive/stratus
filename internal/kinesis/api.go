package kinesis

import (
	"strings"
	"time"
)

// This file is the Go API for consumers inside the emulator, such as event
// source mappings and event targets: they read and write streams without
// going through HTTP, with the same validation and errors (*awsapi.Error) as
// the Kinesis API. A stream is named by its name or its ARN.

// Position is where a read of a shard starts, as a shard iterator type names
// it.
type Position struct {
	// Type is TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER,
	// AFTER_SEQUENCE_NUMBER or AT_TIMESTAMP.
	Type           string
	SequenceNumber string    // for AT_SEQUENCE_NUMBER and AFTER_SEQUENCE_NUMBER
	Timestamp      time.Time // for AT_TIMESTAMP
}

// Record is a data record as ReadShard returns it.
type Record struct {
	SequenceNumber              string
	PartitionKey                string
	Data                        []byte // shared with the stream: do not modify
	ApproximateArrivalTimestamp time.Time
}

// ShardBatch is what one ReadShard call read.
type ShardBatch struct {
	Records []Record
	// Next is where the following read starts: after the last record read,
	// or where this read started when it found none.
	Next               Position
	MillisBehindLatest int64
	// ShardEnded is set when the shard is closed and every record of it has
	// been read: Children then names the shards that took over its hash keys,
	// to read once all their parents have ended.
	ShardEnded bool
	Children   []string
}

// StreamName is the name of the stream that ref, a stream name, stream ARN
// or consumer ARN, names. It fails with ResourceNotFoundException when there
// is no such stream (or consumer).
func (s *Service) StreamName(ref string) (string, error) {
	if strings.Contains(ref, "/consumer/") {
		st, _, err := s.resolveConsumer(consumerRef{ConsumerARN: ref})
		if err != nil {
			return "", err
		}
		return st.name, nil
	}
	st, err := s.lookupRef(ref)
	if err != nil {
		return "", err
	}
	return st.name, nil
}

func (s *Service) lookupRef(ref string) (*stream, error) {
	if strings.HasPrefix(ref, "arn:") {
		return s.lookup("", ref)
	}
	return s.lookup(ref, "")
}

// PutRecord appends a record to the stream, routed by the partition key's
// hash to an open shard, and returns where it landed.
func (s *Service) PutRecord(stream, partitionKey string, data []byte) (shardID, sequenceNumber string, err error) {
	e, err := newEntry(data, partitionKey, "", "")
	if err != nil {
		return "", "", err
	}
	st, err := s.lookupRef(stream)
	if err != nil {
		return "", "", err
	}
	placed, err := s.put(st, []entry{e}, false)
	if err != nil {
		return "", "", err
	}
	return placed[0].shard, formatSeq(placed[0].seq), nil
}

// ReadShard reads up to limit records (1 to 10000; 0 means 10000) of a
// shard from a position, as GetRecords would, without an iterator and so
// without its five-minute expiry. It never waits for records: see Changes.
func (s *Service) ReadShard(stream, shardID string, from Position, limit int) (ShardBatch, error) {
	if limit <= 0 || limit > defaultLimit {
		limit = defaultLimit
	}
	spec := iteratorSpec{kind: from.Type, timestamp: from.Timestamp}
	switch from.Type {
	case "TRIM_HORIZON", "LATEST", "AT_TIMESTAMP":
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		seq, err := parseSeq(from.SequenceNumber)
		if err != nil {
			return ShardBatch{}, err
		}
		spec.seq = seq
	default:
		return ShardBatch{}, errInvalidArgument("Invalid position type: " + from.Type)
	}
	st, err := s.lookupRef(stream)
	if err != nil {
		return ShardBatch{}, err
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted {
		return ShardBatch{}, s.gone(st)
	}
	sh := st.findShard(shardID)
	if sh == nil {
		return ShardBatch{}, s.shardNotFound(st, shardID)
	}
	if (spec.kind == "AT_SEQUENCE_NUMBER" || spec.kind == "AFTER_SEQUENCE_NUMBER") &&
		(spec.seq < st.firstSeq || spec.seq > st.lastSeq) {
		return ShardBatch{}, errInvalidArgument("SequenceNumber " + from.SequenceNumber + " of shard " + sh.id +
			" in stream " + st.name + " under account " + s.identity.Account + " is invalid.")
	}
	read := readShard(st, sh, spec.position(st, sh), limit, maxResponseBytes)
	out := ShardBatch{MillisBehindLatest: read.millisBehind, ShardEnded: read.ended}
	for _, r := range read.records {
		out.Records = append(out.Records, Record{
			SequenceNumber: formatSeq(r.seq), PartitionKey: r.pk, Data: r.data, ApproximateArrivalTimestamp: r.arrival,
		})
	}
	switch {
	case read.ended:
		for _, c := range st.children(sh) {
			out.Children = append(out.Children, c.ShardId)
		}
	case read.next == 0:
		out.Next = Position{Type: "TRIM_HORIZON"}
	default:
		out.Next = Position{Type: "AFTER_SEQUENCE_NUMBER", SequenceNumber: formatSeq(max(read.next-1, sh.startSeq))}
	}
	return out, nil
}

// Changes returns a channel closed at the next change of the stream: a
// record put, a reshard, or the stream's deletion. A poller waits on it
// instead of reading again and again.
func (s *Service) Changes(stream string) (<-chan struct{}, error) {
	st, err := s.lookupRef(stream)
	if err != nil {
		return nil, err
	}
	return st.waitChannel(), nil
}
