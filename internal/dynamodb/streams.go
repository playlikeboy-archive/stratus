package dynamodb

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

// Stream view types: what a stream record holds of the item besides its keys.
const (
	StreamKeysOnly        = "KEYS_ONLY"
	StreamNewImage        = "NEW_IMAGE"
	StreamOldImage        = "OLD_IMAGE"
	StreamNewAndOldImages = "NEW_AND_OLD_IMAGES"
)

// Stream statuses. A stream is ENABLED or DISABLED at once, never ENABLING
// or DISABLING.
const (
	StreamEnabled  = "ENABLED"
	StreamDisabled = "DISABLED"
)

// Event names of stream records.
const (
	EventInsert = "INSERT"
	EventModify = "MODIFY"
	EventRemove = "REMOVE"
)

const (
	// streamRetention is how long DynamoDB keeps a stream record, and a
	// disabled stream; TrimStreams applies it.
	streamRetention = 24 * time.Hour
	// streamEventVersion is the eventVersion of every record.
	streamEventVersion = "1.1"
	// seqDigits is the length of a sequence number: "1" and the number,
	// zero-padded, so that they sort as strings do.
	seqDigits = 20
)

var (
	// ErrStreamNotFound is the error of the stream Go API for a stream ARN
	// the emulator does not know.
	ErrStreamNotFound = errors.New("dynamodb: stream not found")
	// ErrStreamTrimmed is the error of StreamRecords for a position whose
	// records TrimStreams has dropped.
	ErrStreamTrimmed = errors.New("dynamodb: the stream records at that position were trimmed")
)

// StreamRecord is one record of a DynamoDB stream, in the shape GetRecords
// returns it, and as a Lambda event's record has it but for eventSourceARN.
// Records handed out are shared with the stream: callers must not modify
// them.
type StreamRecord struct {
	EventID      string           `json:"eventID"`
	EventName    string           `json:"eventName"`
	EventVersion string           `json:"eventVersion"`
	EventSource  string           `json:"eventSource"`
	AWSRegion    string           `json:"awsRegion"`
	DynamoDB     StreamRecordData `json:"dynamodb"`
	// UserIdentity is set on the records of a deletion by TTL only.
	UserIdentity *UserIdentity `json:"userIdentity,omitempty"`
}

// StreamRecordData is the item-level part of a stream record.
type StreamRecordData struct {
	// ApproximateCreationDateTime is in epoch seconds.
	ApproximateCreationDateTime int64     `json:"ApproximateCreationDateTime"`
	Keys                        attr.Item `json:"Keys"`
	NewImage                    attr.Item `json:"NewImage,omitempty"`
	OldImage                    attr.Item `json:"OldImage,omitempty"`
	SequenceNumber              string    `json:"SequenceNumber"`
	SizeBytes                   int64     `json:"SizeBytes"`
	StreamViewType              string    `json:"StreamViewType"`
}

// UserIdentity names who made a change: DynamoDB itself, for TTL.
type UserIdentity struct {
	PrincipalID string `json:"PrincipalId"` //nolint:revive // the wire name
	Type        string `json:"Type"`
}

// ttlIdentity is the userIdentity of a record written by a TTL deletion.
var ttlIdentity = &UserIdentity{PrincipalID: "dynamodb.amazonaws.com", Type: "Service"}

// stream is one stream of a table, with its single shard. Everything in it
// is guarded by the service's lock.
type stream struct {
	arn, label, table string
	viewType          string
	keySchema         []keySchemaElement
	created           time.Time
	shardID           string
	region            string
	enabled           bool
	disabledAt        time.Time
	// first is the shard's first sequence number; next is one past its
	// latest record's; horizon is the first not trimmed. Sequence numbers
	// are unique in the service, so a stream's have gaps.
	first, next, horizon uint64
	records              []storedRecord
	watchers             map[chan struct{}]struct{}
}

// storedRecord is a record and the exact time it was written, for trimming.
type storedRecord struct {
	seq    uint64
	at     time.Time
	record StreamRecord
}

func formatSeq(n uint64) string {
	return "1" + fmt.Sprintf("%0*d", seqDigits, n)
}

func parseSeq(s string) (uint64, bool) {
	if len(s) != seqDigits+1 || s[0] != '1' {
		return 0, false
	}
	n, err := strconv.ParseUint(s[1:], 10, 64)
	return n, err == nil
}

// streamLabel is a stream's label: its creation time, to the millisecond,
// as DynamoDB writes it.
func streamLabel(at time.Time) string {
	return at.UTC().Format("2006-01-02T15:04:05.000")
}

func checkStreamViewType(v string) error {
	switch v {
	case "", StreamKeysOnly, StreamNewImage, StreamOldImage, StreamNewAndOldImages:
		return nil
	}
	return errValidation("1 validation error detected: Value '%s' at 'streamSpecification.streamViewType' "+
		"failed to satisfy constraint: Member must satisfy enum value set: [NEW_IMAGE, OLD_IMAGE, "+
		"NEW_AND_OLD_IMAGES, KEYS_ONLY]", v)
}

// enableStream gives t a new, enabled stream; the caller holds the lock.
// Its label is its creation time, moved on a millisecond while it is the
// label of another stream of the table.
func (s *Service) enableStream(t *table, viewType string) {
	at := s.clock.Now().UTC().Truncate(time.Millisecond)
	for {
		if _, taken := s.streams[t.arn+"/stream/"+streamLabel(at)]; !taken {
			break
		}
		at = at.Add(time.Millisecond)
	}
	label := streamLabel(at)
	st := &stream{
		arn: t.arn + "/stream/" + label, label: label, table: t.spec.Name, viewType: viewType,
		keySchema: keySchemaOf(t.spec.PartitionKey, t.spec.SortKey), created: at,
		shardID: fmt.Sprintf("shardId-%020d-%s", at.UnixMilli(), strings.ReplaceAll(awsapi.NewID(), "-", "")[:8]),
		region:  s.identity.Region, enabled: true, first: s.seq + 1, next: s.seq + 1, horizon: s.seq + 1,
		watchers: map[chan struct{}]struct{}{},
	}
	s.streams[st.arn] = st
	t.stream = st
}

// disable closes the stream's shard: it is read to its end and gets no more
// records.
func (st *stream) disable(now time.Time) {
	if !st.enabled {
		return
	}
	st.enabled, st.disabledAt = false, now
	st.wake()
}

func (st *stream) wake() {
	for ch := range st.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// emit writes the record of a change of the table's items to its stream:
// INSERT, MODIFY or REMOVE, or nothing when the change changed nothing.
// identity is set for a deletion by TTL. The caller holds the lock.
func (s *Service) emit(t *table, old, new attr.Item, identity *UserIdentity) {
	st := t.stream
	if st == nil || !st.enabled {
		return
	}
	var name string
	switch {
	case old == nil && new == nil:
		return
	case old == nil:
		name = EventInsert
	case new == nil:
		name = EventRemove
	default:
		if attr.Equal(attr.Map(old), attr.Map(new)) {
			return
		}
		name = EventModify
	}
	item := new
	if item == nil {
		item = old
	}
	now := s.clock.Now()
	s.seq++
	seq := s.seq
	data := StreamRecordData{
		ApproximateCreationDateTime: now.Unix(),
		Keys:                        t.keyOf(item),
		SequenceNumber:              formatSeq(seq),
		StreamViewType:              st.viewType,
	}
	if st.viewType == StreamNewImage || st.viewType == StreamNewAndOldImages {
		data.NewImage = new
	}
	if st.viewType == StreamOldImage || st.viewType == StreamNewAndOldImages {
		data.OldImage = old
	}
	data.SizeBytes = int64(attr.ItemSize(data.Keys) + attr.ItemSize(data.NewImage) + attr.ItemSize(data.OldImage))
	st.records = append(st.records, storedRecord{seq: seq, at: now, record: StreamRecord{
		EventID:      strings.ReplaceAll(awsapi.NewID(), "-", ""),
		EventName:    name,
		EventVersion: streamEventVersion,
		EventSource:  "aws:dynamodb",
		AWSRegion:    st.region,
		DynamoDB:     data,
		UserIdentity: identity,
	}})
	st.next = seq + 1
	st.wake()
}

// indexFrom is the index of the first stored record at or after seq.
func (st *stream) indexFrom(seq uint64) int {
	i, _ := slices.BinarySearchFunc(st.records, seq, func(r storedRecord, seq uint64) int {
		switch {
		case r.seq < seq:
			return -1
		case r.seq > seq:
			return 1
		}
		return 0
	})
	return i
}

// lastSeq is the sequence number of the stream's latest record; ok is false
// when it has none.
func (st *stream) lastSeq() (uint64, bool) {
	if st.next == st.first {
		return 0, false
	}
	return st.next - 1, true
}

// StreamInfo describes a stream.
type StreamInfo struct {
	ARN       string
	Label     string
	TableName string
	ViewType  string
	// Status is StreamEnabled, or StreamDisabled once the stream is disabled
	// or its table deleted: its records can still be read.
	Status  string
	Created time.Time
	// LastSequenceNumber is that of the stream's latest record; empty when it
	// has none. A consumer that starts at LATEST reads after it.
	LastSequenceNumber string
}

func (st *stream) info() StreamInfo {
	i := StreamInfo{
		ARN: st.arn, Label: st.label, TableName: st.table, ViewType: st.viewType, Status: StreamDisabled,
		Created: st.created,
	}
	if st.enabled {
		i.Status = StreamEnabled
	}
	if last, ok := st.lastSeq(); ok {
		i.LastSequenceNumber = formatSeq(last)
	}
	return i
}

// sortedStreams lists the streams of table, or every one when table is
// empty, by table and then by creation; the caller holds the lock.
func (s *Service) sortedStreams(table string) []*stream {
	var out []*stream
	for _, st := range s.streams {
		if table == "" || st.table == table {
			out = append(out, st)
		}
	}
	slices.SortFunc(out, func(a, b *stream) int {
		if c := strings.Compare(a.table, b.table); c != 0 {
			return c
		}
		return strings.Compare(a.arn, b.arn)
	})
	return out
}

// Streams lists the streams of a table, or of every table when table is
// empty, enabled or not, by table and then by creation. The streams of a
// deleted table are listed until TrimStreams drops them.
func (s *Service) Streams(table string) []StreamInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []StreamInfo
	for _, st := range s.sortedStreams(table) {
		out = append(out, st.info())
	}
	return out
}

// Stream describes one stream; it fails with ErrStreamNotFound.
func (s *Service) Stream(arn string) (StreamInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[arn]
	if !ok {
		return StreamInfo{}, ErrStreamNotFound
	}
	return st.info(), nil
}

// LatestStreamARN is the ARN of the table's enabled stream; empty when the
// table does not exist or has no enabled stream.
func (s *Service) LatestStreamARN(table string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tables[table]; ok && t.stream != nil && t.stream.enabled {
		return t.stream.arn
	}
	return ""
}

// StreamRecords returns up to limit records of the stream (all of them when
// limit < 1), in order, starting after the record of sequence number after;
// with after empty, from the oldest record kept. It fails with
// ErrStreamNotFound, and with ErrStreamTrimmed when records after that one
// were trimmed. An empty result means the consumer has read everything: it
// may wait with WatchStream. The records must not be modified.
func (s *Service) StreamRecords(arn, after string, limit int) ([]StreamRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[arn]
	if !ok {
		return nil, ErrStreamNotFound
	}
	from := st.horizon
	if after != "" {
		seq, ok := parseSeq(after)
		if !ok {
			return nil, fmt.Errorf("dynamodb: %q is not a sequence number of the stream", after)
		}
		if seq+1 < st.horizon {
			return nil, ErrStreamTrimmed
		}
		from = seq + 1
	}
	i := st.indexFrom(from)
	end := len(st.records)
	if limit > 0 {
		end = min(end, i+limit)
	}
	out := make([]StreamRecord, 0, end-i)
	for _, r := range st.records[i:end] {
		out = append(out, r.record)
	}
	return out, nil
}

// WatchStream returns a channel that receives a value after records are
// added to the stream, after it is disabled, and after a reset drops it; one
// value may stand for many changes. stop ends the watch. It fails with
// ErrStreamNotFound.
func (s *Service) WatchStream(arn string) (changes <-chan struct{}, stop func(), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[arn]
	if !ok {
		return nil, nil, ErrStreamNotFound
	}
	ch := make(chan struct{}, 1)
	st.watchers[ch] = struct{}{}
	return ch, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(st.watchers, ch)
	}, nil
}

// TrimStreams applies DynamoDB Streams' 24-hour retention, by the service's
// clock: it drops the records older than that, and the disabled streams
// disabled longer ago, and returns how many records it dropped. Nothing calls
// it by itself, so tests stay deterministic.
func (s *Service) TrimStreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.clock.Now().Add(-streamRetention)
	trimmed := 0
	for arn, st := range s.streams {
		n := 0
		for n < len(st.records) && st.records[n].at.Before(cutoff) {
			n++
		}
		if n > 0 {
			st.horizon = st.records[n-1].seq + 1
			st.records = slices.Delete(slices.Clone(st.records), 0, n)
			trimmed += n
		}
		if !st.enabled && st.disabledAt.Before(cutoff) {
			trimmed += len(st.records)
			delete(s.streams, arn)
			st.wake()
		}
	}
	return trimmed
}
