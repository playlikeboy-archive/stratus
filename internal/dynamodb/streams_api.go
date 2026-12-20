package dynamodb

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	streamsTargetPrefix = "DynamoDBStreams_20120810."
	streamsNamespace    = "com.amazonaws.dynamodbstreams"

	// streamIteratorTTL is how long a shard iterator stays valid.
	streamIteratorTTL = 15 * time.Minute
	// maxStreamRecordsBytes is what one GetRecords call returns at most.
	maxStreamRecordsBytes = 1 << 20
)

// StreamsAPI serves the DynamoDB Streams API (X-Amz-Target
// DynamoDBStreams_20120810.*) over the streams of a Service. Its state is the
// Service's: resetting the Service resets it.
type StreamsAPI struct {
	s *Service
}

// StreamsAPI returns the DynamoDB Streams API of the service, to register
// with the gateway beside it.
func (s *Service) StreamsAPI() *StreamsAPI { return &StreamsAPI{s: s} }

// Name is the API's name; its clients sign with the scope dynamodb, but name
// their operation in X-Amz-Target, which routes them here.
func (a *StreamsAPI) Name() string         { return "dynamodbstreams" }
func (a *StreamsAPI) TargetPrefix() string { return streamsTargetPrefix }

// Reset does nothing: the streams are the Service's, which drops them.
func (a *StreamsAPI) Reset() {}

var streamOperations = map[string]operation{
	"ListStreams":      op((*Service).listStreamsOp),
	"DescribeStream":   op((*Service).describeStreamOp),
	"GetShardIterator": op((*Service).getShardIteratorOp),
	"GetRecords":       op((*Service).getRecordsOp),
}

func (a *StreamsAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), streamsTargetPrefix)
	handle, ok := streamOperations[name]
	var out any
	var err error
	if !ok {
		err = errStreams("UnknownOperationException", "stratus does not implement the DynamoDB Streams operation "+
			name+".")
	} else {
		var body []byte
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
		if err != nil {
			err = errValidation("The request body could not be read or is too large.")
		} else if a.s.authz != nil {
			err = a.s.authorize(r, streamAuthorizations, name, body)
		}
		if err == nil && a.s.faults != nil {
			err = a.s.fault(r, a.Name(), streamAuthorizations, name, body)
		}
		if err == nil {
			out, err = handle(a.s, body)
		}
	}
	if err != nil {
		e := asAPIError(err)
		if e.namespace == namespace {
			e.namespace = streamsNamespace
		}
		writeError(w, e)
		return
	}
	awsapi.WriteJSON(w, contentType, http.StatusOK, out)
}

func errStreams(code, message string) *apiError {
	return &apiError{status: http.StatusBadRequest, namespace: streamsNamespace, code: code, message: message}
}

func errStreamResource(arn string) *apiError {
	return errStreams("ResourceNotFoundException", "Requested resource not found: Stream: "+arn+" not found")
}

type listStreamsInput struct {
	TableName               string
	ExclusiveStartStreamArn string
	Limit                   *int
}

type streamSummary struct {
	StreamArn   string
	StreamLabel string
	TableName   string
}

type listStreamsOutput struct {
	Streams                []streamSummary
	LastEvaluatedStreamArn string `json:",omitempty"`
}

func (s *Service) listStreamsOp(in listStreamsInput) (any, error) {
	limit := 100
	if in.Limit != nil {
		if *in.Limit < 1 || *in.Limit > 100 {
			return nil, errValidation("1 validation error detected: Value '%d' at 'limit' failed to satisfy "+
				"constraint: Member must have value less than or equal to 100 and greater than or equal to 1",
				*in.Limit)
		}
		limit = *in.Limit
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	streams := s.sortedStreams(in.TableName)
	if _, ok := s.tables[in.TableName]; in.TableName != "" && !ok && len(streams) == 0 {
		return nil, errStreams("ResourceNotFoundException", "Requested resource not found: Table: "+
			in.TableName+" not found")
	}
	if in.ExclusiveStartStreamArn != "" {
		for i, st := range streams {
			if st.arn == in.ExclusiveStartStreamArn {
				streams = streams[i+1:]
				break
			}
		}
	}
	out := listStreamsOutput{Streams: []streamSummary{}}
	for i, st := range streams {
		if i == limit {
			out.LastEvaluatedStreamArn = streams[i-1].arn
			break
		}
		out.Streams = append(out.Streams, streamSummary{StreamArn: st.arn, StreamLabel: st.label, TableName: st.table})
	}
	return out, nil
}

type describeStreamInput struct {
	StreamArn             string
	ExclusiveStartShardId string //nolint:revive // the wire name
	Limit                 *int
	ShardFilter           *struct {
		Type    string
		ShardId string //nolint:revive // the wire name
	}
}

type sequenceNumberRange struct {
	StartingSequenceNumber string
	EndingSequenceNumber   string `json:",omitempty"`
}

type shardDescription struct {
	ShardId             string //nolint:revive // the wire name
	SequenceNumberRange sequenceNumberRange
}

type streamDescription struct {
	StreamArn               string
	StreamLabel             string
	StreamStatus            string
	StreamViewType          string
	CreationRequestDateTime float64
	TableName               string
	KeySchema               []keySchemaElement
	Shards                  []shardDescription
	LastEvaluatedShardId    string `json:",omitempty"` //nolint:revive // the wire name
}

// describeStreamOp describes the stream and its one shard. A shard filter on
// CHILD_SHARDS finds none: the shard never splits.
func (s *Service) describeStreamOp(in describeStreamInput) (any, error) {
	if in.Limit != nil && (*in.Limit < 1 || *in.Limit > 100) {
		return nil, errValidation("1 validation error detected: Value '%d' at 'limit' failed to satisfy "+
			"constraint: Member must have value less than or equal to 100 and greater than or equal to 1", *in.Limit)
	}
	if in.ShardFilter != nil && in.ShardFilter.Type != "CHILD_SHARDS" {
		return nil, errValidation("1 validation error detected: Value '%s' at 'shardFilter.type' failed to "+
			"satisfy constraint: Member must satisfy enum value set: [CHILD_SHARDS]", in.ShardFilter.Type)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.streamOf(in.StreamArn)
	if err != nil {
		return nil, err
	}
	d := streamDescription{
		StreamArn: st.arn, StreamLabel: st.label, StreamStatus: st.info().Status, StreamViewType: st.viewType,
		CreationRequestDateTime: epochSeconds(st.created), TableName: st.table, KeySchema: st.keySchema,
		Shards: []shardDescription{},
	}
	if in.ExclusiveStartShardId == "" && in.ShardFilter == nil {
		shard := shardDescription{ShardId: st.shardID, SequenceNumberRange: sequenceNumberRange{
			StartingSequenceNumber: formatSeq(st.first),
		}}
		if last, ok := st.lastSeq(); ok && !st.enabled {
			shard.SequenceNumberRange.EndingSequenceNumber = formatSeq(last)
		}
		d.Shards = append(d.Shards, shard)
	}
	return map[string]streamDescription{"StreamDescription": d}, nil
}

// streamOf finds a stream by ARN; the caller holds the lock.
func (s *Service) streamOf(arn string) (*stream, error) {
	if arn == "" {
		return nil, errValidation("1 validation error detected: Value null at 'streamArn' failed to satisfy " +
			"constraint: Member must not be null")
	}
	st, ok := s.streams[arn]
	if !ok {
		return nil, errStreamResource(arn)
	}
	return st, nil
}

// streamIterator is the state behind a shard iterator: a position in the
// shard of a stream, and when it was issued. next 0 is the trim horizon,
// wherever it has moved to.
type streamIterator struct {
	arn    string
	next   uint64
	issued time.Time
}

func (it streamIterator) encode() string {
	raw := fmt.Sprintf("v1|%s|%d|%d", it.arn, it.next, it.issued.UnixMilli())
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeStreamIterator(token string) (streamIterator, error) {
	invalid := errValidation("Invalid ShardIterator")
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return streamIterator{}, invalid
	}
	f := strings.Split(string(raw), "|")
	if len(f) != 4 || f[0] != "v1" {
		return streamIterator{}, invalid
	}
	next, err1 := strconv.ParseUint(f[2], 10, 64)
	ms, err2 := strconv.ParseInt(f[3], 10, 64)
	if err1 != nil || err2 != nil {
		return streamIterator{}, invalid
	}
	return streamIterator{arn: f[1], next: next, issued: time.UnixMilli(ms)}, nil
}

type getShardIteratorInput struct {
	StreamArn         string
	ShardId           string //nolint:revive // the wire name
	ShardIteratorType string
	SequenceNumber    string
	Timestamp         *float64
}

func (s *Service) getShardIteratorOp(in getShardIteratorInput) (any, error) {
	switch in.ShardIteratorType {
	case "TRIM_HORIZON", "LATEST", "AT_TIMESTAMP":
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		if in.SequenceNumber == "" {
			return nil, errValidation("SequenceNumber is required for ShardIteratorType %s", in.ShardIteratorType)
		}
	default:
		return nil, errValidation("1 validation error detected: Value '%s' at 'shardIteratorType' failed to "+
			"satisfy constraint: Member must satisfy enum value set: [AFTER_SEQUENCE_NUMBER, AT_SEQUENCE_NUMBER, "+
			"AT_TIMESTAMP, LATEST, TRIM_HORIZON]", in.ShardIteratorType)
	}
	if in.ShardIteratorType == "AT_TIMESTAMP" && in.Timestamp == nil {
		return nil, errValidation("Timestamp is required for ShardIteratorType AT_TIMESTAMP")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.streamOf(in.StreamArn)
	if err != nil {
		return nil, err
	}
	if in.ShardId != st.shardID {
		return nil, errStreams("ResourceNotFoundException", "Requested resource not found: Shard: "+in.ShardId+
			" in Stream: "+st.arn+" not found")
	}
	it := streamIterator{arn: st.arn, issued: s.clock.Now()}
	switch in.ShardIteratorType {
	case "LATEST":
		it.next = st.next
	case "AT_TIMESTAMP":
		at := time.UnixMilli(int64(*in.Timestamp * 1000))
		it.next = st.next
		for _, r := range st.records {
			if !r.at.Before(at) {
				it.next = r.seq
				break
			}
		}
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		seq, ok := parseSeq(in.SequenceNumber)
		last, has := st.lastSeq()
		if !ok || !has || seq < st.first || seq > last {
			return nil, errValidation("Invalid SequenceNumber %s for shard %s of stream %s", in.SequenceNumber,
				st.shardID, st.arn)
		}
		if seq < st.horizon {
			return nil, errStreams("TrimmedDataAccessException", "The requested sequence number "+
				in.SequenceNumber+" is beyond the trim horizon of the shard")
		}
		it.next = seq
		if in.ShardIteratorType == "AFTER_SEQUENCE_NUMBER" {
			it.next++
		}
	}
	return map[string]string{"ShardIterator": it.encode()}, nil
}

type getRecordsInput struct {
	ShardIterator string
	Limit         *int
}

type getRecordsOutput struct {
	Records           []StreamRecord
	NextShardIterator string `json:",omitempty"`
}

// getRecordsOp reads from the iterator's position at once, never waiting.
// The next iterator of a disabled stream's shard read to its end is absent:
// the shard is closed.
func (s *Service) getRecordsOp(in getRecordsInput) (any, error) {
	limit := 1000
	if in.Limit != nil {
		if *in.Limit < 1 || *in.Limit > 1000 {
			return nil, errValidation("1 validation error detected: Value '%d' at 'limit' failed to satisfy "+
				"constraint: Member must have value less than or equal to 1000 and greater than or equal to 1",
				*in.Limit)
		}
		limit = *in.Limit
	}
	if in.ShardIterator == "" {
		return nil, errValidation("1 validation error detected: Value null at 'shardIterator' failed to " +
			"satisfy constraint: Member must not be null")
	}
	it, err := decodeStreamIterator(in.ShardIterator)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[it.arn]
	if !ok {
		return nil, errStreams("ResourceNotFoundException", "Requested resource not found: the shard iterator "+
			"refers to a stream that does not exist: "+it.arn)
	}
	now := s.clock.Now()
	if now.Sub(it.issued) > streamIteratorTTL {
		return nil, errStreams("ExpiredIteratorException", "Iterator expired. The iterator was created at time "+
			it.issued.UTC().Format(time.RFC1123)+" while right now the time is "+now.UTC().Format(time.RFC1123))
	}
	next := it.next
	if next == 0 {
		next = st.horizon
	} else if next < st.horizon {
		return nil, errStreams("TrimmedDataAccessException", "The operation attempted to read past the oldest "+
			"stream record in a shard.")
	}
	out := getRecordsOutput{Records: []StreamRecord{}}
	size := 0
	for _, r := range st.records[st.indexFrom(next):] {
		if len(out.Records) == limit {
			break
		}
		size += int(r.record.DynamoDB.SizeBytes)
		if size > maxStreamRecordsBytes && len(out.Records) > 0 {
			break
		}
		out.Records = append(out.Records, r.record)
		next = r.seq + 1
	}
	if st.enabled || next < st.next {
		out.NextShardIterator = streamIterator{arn: st.arn, next: next, issued: now}.encode()
	}
	return out, nil
}
