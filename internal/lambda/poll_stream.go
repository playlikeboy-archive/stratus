package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/stratus-emulator/stratus/internal/awsapi"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb"
)

// streamShard is the checkpoint key of a DynamoDB stream, which stratus
// keeps as one shard.
const streamShard = "stream"

// streamItem is one record of a Kinesis or DynamoDB stream, ready for an
// event.
type streamItem struct {
	seq     string
	arrival time.Time
	record  any
	// raw is the record as the event has it, set by handleStreamBatch.
	raw json.RawMessage
}

// streamSource says where a batch of stream records came from, for the
// on-failure destination.
type streamSource struct {
	shard string
	arn   string
	kind  string
}

// handleStreamBatch hands the records read from one shard to the function,
// in order. Lambda sends a batch in one call only up to the payload limit of
// a synchronous invocation (6 MB), so records that add up to more go in
// several calls, each handled and checkpointed as a batch of its own. A
// record that is over the limit alone can never be invoked with: it goes to
// the on-failure destination and is skipped, so that the shard moves on. It
// returns false when it was stopped before the records were done.
func (s *Service) handleStreamBatch(ctx context.Context, m *mapping, cfg mapping, src streamSource, items []streamItem) bool {
	raws := make([]json.RawMessage, len(items))
	for i := range items {
		items[i].raw = marshalRecord(items[i].record)
		raws[i] = items[i].raw
	}
	start := 0
	for _, end := range payloadChunks(raws, s.batchPayload) {
		chunk := items[start:end]
		if recordsEventSize(raws[start:end]) > s.batchPayload {
			s.setResult(m, "PROBLEM: A record is larger than the invocation payload limit")
			s.streamFailed(cfg, src, chunk, 0, Result{}, errRequestTooLarge("The record "+chunk[0].seq+
				" makes an event larger than "+strconv.Itoa(s.batchPayload)+" bytes, the limit of a synchronous invocation"))
			s.checkpoint(m, src.shard, chunk[0].seq)
		} else if !s.handleStreamChunk(ctx, m, cfg, src, chunk) {
			return false
		}
		start = end
	}
	return true
}

// handleStreamChunk invokes the function with a batch of one shard until
// it succeeds, as Lambda does by default, and checkpoints it. With
// BisectBatchOnFunctionError a failed batch is split in two; with
// MaximumRetryAttempts or MaximumRecordAgeInSeconds the records are given
// up after that, sent to the on-failure destination and skipped. It returns
// false when it was stopped before the batch was done.
func (s *Service) handleStreamChunk(ctx context.Context, m *mapping, cfg mapping, src streamSource, items []streamItem) bool {
	attempts := 0
	delay := s.streamRetryDelay
	for len(items) > 0 {
		records := make([]json.RawMessage, len(items))
		ids := make([]string, len(items))
		for i, it := range items {
			records[i], ids[i] = it.raw, it.seq
		}
		res, err := s.InvokeContext(ctx, mappingFunction(cfg), recordsEvent(records), false, InvokeOptions{})
		if ctx.Err() != nil {
			return false
		}
		failedFrom := 0
		if err == nil && res.FunctionError == "" {
			failedFrom = -1
			if slices.Contains(cfg.FunctionResponseTypes, "ReportBatchItemFailures") {
				failed, ok := batchItemFailures(res.Payload, ids)
				switch {
				case !ok:
					failedFrom = 0
				case len(failed) > 0:
					failedFrom = len(ids)
					for _, f := range failed {
						failedFrom = min(failedFrom, slices.Index(ids, f))
					}
				}
			}
		}
		if failedFrom < 0 {
			s.checkpoint(m, src.shard, items[len(items)-1].seq)
			s.setResult(m, "OK")
			return true
		}
		if failedFrom > 0 {
			s.checkpoint(m, src.shard, items[failedFrom-1].seq)
			items = items[failedFrom:]
		}
		s.setResult(m, "PROBLEM: Function call failed")
		attempts++
		if cfg.Bisect && len(items) > 1 {
			half := len(items) / 2
			if !s.handleStreamChunk(ctx, m, cfg, src, items[:half]) {
				return false
			}
			items = items[half:]
			continue
		}
		if s.exhausted(cfg, attempts, items) {
			s.streamFailed(cfg, src, items, attempts, res, err)
			s.checkpoint(m, src.shard, items[len(items)-1].seq)
			return true
		}
		if !sleep(ctx, delay) {
			return false
		}
		delay = min(2*delay, s.maxStreamRetryDelay)
	}
	return true
}

func (s *Service) exhausted(cfg mapping, attempts int, items []streamItem) bool {
	if cfg.MaxRetries >= 0 && attempts > cfg.MaxRetries {
		return true
	}
	return cfg.MaxRecordAge >= 0 && s.now().Sub(items[0].arrival) > time.Duration(cfg.MaxRecordAge)*time.Second
}

// streamFailed sends the record of a batch that was given up to the
// mapping's on-failure destination.
func (s *Service) streamFailed(cfg mapping, src streamSource, items []streamItem, attempts int, res Result, invokeErr error) {
	if cfg.OnFailure == "" {
		return
	}
	condition := "RetryAttemptsExhausted"
	if cfg.MaxRecordAge >= 0 && s.now().Sub(items[0].arrival) > time.Duration(cfg.MaxRecordAge)*time.Second {
		condition = "RecordAgeExceeded"
	}
	responseContext := map[string]any{"statusCode": 200, "executedVersion": res.ExecutedVersion, "functionError": res.FunctionError}
	if invokeErr != nil {
		responseContext = map[string]any{"statusCode": 500, "functionError": "Unhandled", "errorMessage": invokeErr.Error()}
	}
	info := map[string]any{
		"shardId":             src.shard,
		"startSequenceNumber": items[0].seq,
		"endSequenceNumber":   items[len(items)-1].seq,
		"batchSize":           len(items),
		"streamArn":           src.arn,
	}
	key := "KinesisBatchInfo"
	format := func(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
	if src.kind == sourceDynamoDB {
		key = "DDBStreamBatchInfo"
	}
	info["approximateArrivalOfFirstRecord"] = format(items[0].arrival)
	info["approximateArrivalOfLastRecord"] = format(items[len(items)-1].arrival)
	record := map[string]any{
		"requestContext": map[string]any{
			"requestId": res.RequestID, "functionArn": s.functionARN(cfg.FunctionName),
			"condition": condition, "approximateInvokeCount": attempts,
		},
		"responseContext": responseContext,
		"version":         "1.0",
		"timestamp":       format(s.now()),
		key:               info,
	}
	body, _ := json.Marshal(record) // plain values always marshal
	s.send(cfg.OnFailure, body, nil)
}

// --- Kinesis ---

func kinesisStreamName(arn string) string {
	return arn[strings.LastIndex(arn, "/")+1:]
}

type kinesisError struct {
	code    string
	message string
}

func (e *kinesisError) Error() string { return e.code + ": " + e.message }

// kinesisCall runs a Kinesis operation through the service's own API, in
// process.
func (s *Service) kinesisCall(op string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Amz-Target", "Kinesis_20131202."+op)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	// The poller is the emulator's own caller: IAM enforcement lets it be.
	req = req.WithContext(awsapi.WithCaller(req.Context(), awsapi.Caller{
		Account: s.identity.Account, PrincipalARN: "arn:aws:iam::" + s.identity.Account + ":root", Internal: true}))
	rec := httptest.NewRecorder()
	s.cfg.Kinesis.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		var e struct {
			Type    string `json:"__type"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &e)
		return &kinesisError{code: e.Type[strings.LastIndex(e.Type, "#")+1:], message: e.Message}
	}
	return json.Unmarshal(rec.Body.Bytes(), out)
}

type kinesisShard struct {
	ShardId               string //nolint:revive // the wire name
	ParentShardId         string //nolint:revive // the wire name
	AdjacentParentShardId string //nolint:revive // the wire name
}

func (s *Service) listShards(stream string) ([]kinesisShard, error) {
	var shards []kinesisShard
	in := map[string]any{"StreamName": stream}
	for {
		var out struct {
			Shards    []kinesisShard
			NextToken string
		}
		if err := s.kinesisCall("ListShards", in, &out); err != nil {
			return nil, err
		}
		shards = append(shards, out.Shards...)
		if out.NextToken == "" {
			return shards, nil
		}
		in = map[string]any{"NextToken": out.NextToken}
	}
}

func (s *Service) shardIterator(stream, shard, kind, seq string, at *time.Time) (string, error) {
	in := map[string]any{"StreamName": stream, "ShardId": shard, "ShardIteratorType": kind}
	if seq != "" {
		in["StartingSequenceNumber"] = seq
	}
	if at != nil {
		in["Timestamp"] = float64(at.UnixMilli()) / 1000
	}
	var out struct{ ShardIterator string }
	err := s.kinesisCall("GetShardIterator", in, &out)
	return out.ShardIterator, err
}

type kinesisRecord struct {
	SequenceNumber              string
	ApproximateArrivalTimestamp float64
	Data                        string // base64, as the event has it
	PartitionKey                string
}

// pollKinesis polls every shard of the stream; a child shard of a reshard
// is polled once its parents are read to their ends: the one parent of a
// split, and both parents of a merge.
func (s *Service) pollKinesis(ctx context.Context, m *mapping, cfg mapping) {
	stream := kinesisStreamName(cfg.EventSourceArn)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		running  = map[string]bool{}
		finished = map[string]bool{}
		// LATEST positions taken at creation, each used by the first
		// poll of its shard only.
		initial = maps.Clone(cfg.iterators)
	)
	defer wg.Wait()
	for ctx.Err() == nil {
		shards, err := s.listShards(stream)
		if err != nil {
			s.setResult(m, "PROBLEM: "+err.Error())
			sleep(ctx, time.Second)
			continue
		}
		known := map[string]bool{}
		for _, sh := range shards {
			known[sh.ShardId] = true
		}
		mu.Lock()
		for _, sh := range shards {
			if running[sh.ShardId] || finished[sh.ShardId] {
				continue
			}
			// A parent that is no longer listed has been trimmed.
			pending := func(parent string) bool { return parent != "" && known[parent] && !finished[parent] }
			if pending(sh.ParentShardId) || pending(sh.AdjacentParentShardId) {
				continue
			}
			running[sh.ShardId] = true
			first := initial[sh.ShardId]
			delete(initial, sh.ShardId)
			wg.Add(1)
			go func(shard string, child bool) {
				defer wg.Done()
				done := s.pollShard(ctx, m, cfg, stream, shard, child, first)
				mu.Lock()
				defer mu.Unlock()
				delete(running, shard)
				if done {
					finished[shard] = true
				}
			}(sh.ShardId, sh.ParentShardId != "")
		}
		mu.Unlock()
		sleep(ctx, time.Second)
	}
}

// pollShard reads one shard; it returns true once the shard is closed and
// read to its end.
// initial, when not empty, is where the first read starts unless the shard
// has a checkpoint.
func (s *Service) pollShard(ctx context.Context, m *mapping, cfg mapping, stream, shard string, child bool, initial string) bool {
	src := streamSource{shard: shard, arn: cfg.EventSourceArn, kind: sourceKinesis}
	start := func() (string, error) {
		if seq, ok := s.checkpointOf(m, shard); ok {
			return s.shardIterator(stream, shard, "AFTER_SEQUENCE_NUMBER", seq, nil)
		}
		if initial != "" {
			it := initial
			initial = ""
			return it, nil
		}
		switch {
		case child || cfg.StartingPosition == "TRIM_HORIZON":
			return s.shardIterator(stream, shard, "TRIM_HORIZON", "", nil)
		case cfg.StartingPosition == "AT_TIMESTAMP":
			return s.shardIterator(stream, shard, "AT_TIMESTAMP", "", cfg.StartingTimestamp)
		default:
			return s.shardIterator(stream, shard, "LATEST", "", nil)
		}
	}
	iter, err := start()
	for ctx.Err() == nil {
		if err != nil {
			s.setResult(m, "PROBLEM: "+err.Error())
			if !sleep(ctx, time.Second) {
				return false
			}
			iter, err = start()
			continue
		}
		var items []streamItem
		var next string
		items, next, err = s.readShard(iter, cfg.BatchSize)
		if err != nil {
			var ke *kinesisError
			if errors.As(err, &ke) && ke.code == "ResourceNotFoundException" {
				return false
			}
			continue
		}
		if cfg.Window > 0 && len(items) > 0 {
			deadline := time.Now().Add(time.Duration(cfg.Window) * time.Second)
			for len(items) < cfg.BatchSize && next != "" && time.Now().Before(deadline) {
				if !sleep(ctx, min(s.idlePoll, time.Until(deadline))) {
					return false
				}
				more, n, rerr := s.readShard(next, cfg.BatchSize-len(items))
				if rerr != nil {
					break
				}
				items, next = append(items, more...), n
			}
		}
		if len(items) > 0 {
			if !s.handleStreamBatch(ctx, m, cfg, src, s.kinesisEventRecords(cfg, shard, items)) {
				return false
			}
		}
		if next == "" {
			return true // the shard is closed and read
		}
		iter = next
		if len(items) == 0 && !sleep(ctx, s.idlePoll) {
			return false
		}
	}
	return false
}

func (s *Service) readShard(iter string, limit int) ([]streamItem, string, error) {
	var out struct {
		Records           []kinesisRecord
		NextShardIterator *string
	}
	if err := s.kinesisCall("GetRecords", map[string]any{"ShardIterator": iter, "Limit": limit}, &out); err != nil {
		return nil, "", err
	}
	items := make([]streamItem, len(out.Records))
	for i, r := range out.Records {
		sec := int64(r.ApproximateArrivalTimestamp)
		arrival := time.Unix(sec, int64((r.ApproximateArrivalTimestamp-float64(sec))*1e9))
		items[i] = streamItem{seq: r.SequenceNumber, arrival: arrival, record: r}
	}
	next := ""
	if out.NextShardIterator != nil {
		next = *out.NextShardIterator
	}
	return items, next, nil
}

// kinesisEventRecords turns the records of a shard into Lambda's records.
func (s *Service) kinesisEventRecords(cfg mapping, shard string, items []streamItem) []streamItem {
	out := make([]streamItem, len(items))
	for i, it := range items {
		r := it.record.(kinesisRecord)
		out[i] = streamItem{seq: it.seq, arrival: it.arrival, record: map[string]any{
			"kinesis": map[string]any{
				"kinesisSchemaVersion":        "1.0",
				"partitionKey":                r.PartitionKey,
				"sequenceNumber":              r.SequenceNumber,
				"data":                        r.Data,
				"approximateArrivalTimestamp": r.ApproximateArrivalTimestamp,
			},
			"eventSource":       "aws:kinesis",
			"eventVersion":      "1.0",
			"eventID":           shard + ":" + r.SequenceNumber,
			"eventName":         "aws:kinesis:record",
			"invokeIdentityArn": s.roleOf(cfg.FunctionName),
			"awsRegion":         s.identity.Region,
			"eventSourceARN":    cfg.EventSourceArn,
		}}
	}
	return out
}

func (s *Service) roleOf(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.functions[name]; ok {
		return f.latest.Settings.Role
	}
	return ""
}

// --- DynamoDB Streams ---

// pollDynamoDB reads a table's stream, waiting for changes between reads.
func (s *Service) pollDynamoDB(ctx context.Context, m *mapping, cfg mapping) {
	arn := cfg.EventSourceArn
	src := streamSource{shard: streamShard, arn: arn, kind: sourceDynamoDB}
	tables := s.cfg.DynamoDB
	read := func(limit int) ([]streamItem, error) {
		after, _ := s.checkpointOf(m, streamShard)
		records, err := tables.StreamRecords(arn, after, limit)
		if errors.Is(err, dynamodb.ErrStreamTrimmed) {
			records, err = tables.StreamRecords(arn, "", limit)
		}
		if err != nil {
			return nil, err
		}
		items := make([]streamItem, len(records))
		for i, r := range records {
			items[i] = streamItem{
				seq:     r.DynamoDB.SequenceNumber,
				arrival: time.Unix(r.DynamoDB.ApproximateCreationDateTime, 0),
				record: struct {
					dynamodb.StreamRecord
					EventSourceARN string `json:"eventSourceARN"`
				}{r, arn},
			}
		}
		return items, nil
	}
	for ctx.Err() == nil {
		items, err := read(cfg.BatchSize)
		if err != nil {
			s.setResult(m, "PROBLEM: "+err.Error())
			sleep(ctx, time.Second)
			continue
		}
		if len(items) == 0 {
			s.waitStream(ctx, arn, read)
			continue
		}
		if cfg.Window > 0 && len(items) < cfg.BatchSize {
			sleep(ctx, time.Duration(cfg.Window)*time.Second)
			if items, err = read(cfg.BatchSize); err != nil || len(items) == 0 {
				continue
			}
		}
		if !s.handleStreamBatch(ctx, m, cfg, src, items) {
			return
		}
	}
}

// waitStream waits for a change of the stream, or a second at most.
func (s *Service) waitStream(ctx context.Context, arn string, read func(int) ([]streamItem, error)) {
	changes, stop, err := s.cfg.DynamoDB.WatchStream(arn)
	if err != nil {
		sleep(ctx, time.Second)
		return
	}
	defer stop()
	if items, err := read(1); err != nil || len(items) > 0 {
		return // something came in before the watch began
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-changes:
	case <-timer.C:
	}
}
