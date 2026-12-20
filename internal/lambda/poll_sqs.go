package lambda

import (
	"context"
	"crypto/md5" //nolint:gosec // MD5 is what the SQS wire format prescribes
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/sqs"
)

// longPoll is how long the SQS poller waits for a message in one receive.
const longPoll = 20 * time.Second

// pollQueue reads a queue in batches and invokes the function with each.
// A batch that succeeds is deleted; the messages of one that fails, or the
// items a partial batch response names, stay in the queue and come back
// after their visibility timeout, so that the queue's redrive policy moves
// them to its dead-letter queue in the end.
func (s *Service) pollQueue(ctx context.Context, m *mapping, cfg mapping) {
	queue := cfg.EventSourceArn[strings.LastIndex(cfg.EventSourceArn, ":")+1:]
	for ctx.Err() == nil {
		batch, err := s.receiveBatch(ctx, queue, cfg)
		if err != nil {
			s.setResult(m, "PROBLEM: "+err.Error())
			sleep(ctx, time.Second)
			continue
		}
		if len(batch) == 0 {
			continue
		}
		s.handleQueueBatch(ctx, m, cfg, queue, batch)
	}
}

// receiveBatch receives up to the batch size, waiting up to the batching
// window for more once the first message is in.
func (s *Service) receiveBatch(ctx context.Context, queue string, cfg mapping) ([]sqs.Received, error) {
	wait := longPoll
	first, err := s.cfg.SQS.Receive(ctx, queue, sqs.ReceiveInput{Max: min(cfg.BatchSize, 10), Wait: &wait})
	if err != nil || len(first) == 0 {
		return nil, err
	}
	batch := first
	// Lambda stops gathering once the payload limit is reached.
	size := func(msgs []sqs.Received) (n int) {
		for _, msg := range msgs {
			n += len(msg.Body)
		}
		return n
	}
	gathered := size(batch)
	deadline := time.Now().Add(time.Duration(cfg.Window) * time.Second)
	for len(batch) < cfg.BatchSize && gathered < s.batchPayload && ctx.Err() == nil {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			// Without a window, take what is there already.
			if cfg.Window > 0 {
				break
			}
			remaining = 0
		}
		more, err := s.cfg.SQS.Receive(ctx, queue, sqs.ReceiveInput{Max: min(cfg.BatchSize-len(batch), 10), Wait: &remaining})
		if err != nil || len(more) == 0 {
			break
		}
		batch = append(batch, more...)
		gathered += size(more)
	}
	return batch, nil
}

// handleQueueBatch invokes the function with the messages received. Lambda
// sends a batch in one call only up to the payload limit of a synchronous
// invocation (6 MB), so messages that add up to more go in several calls. A
// message over the limit alone is still tried: the invocation is refused,
// the message stays in the queue, and its redrive policy takes it away.
func (s *Service) handleQueueBatch(ctx context.Context, m *mapping, cfg mapping, queue string, batch []sqs.Received) {
	records := make([]json.RawMessage, len(batch))
	for i, msg := range batch {
		records[i] = marshalRecord(s.queueRecord(cfg.EventSourceArn, msg))
	}
	start := 0
	for _, end := range payloadChunks(records, s.batchPayload) {
		if ctx.Err() != nil {
			return
		}
		s.handleQueueChunk(ctx, m, cfg, queue, batch[start:end], records[start:end])
		start = end
	}
}

func (s *Service) handleQueueChunk(ctx context.Context, m *mapping, cfg mapping, queue string, batch []sqs.Received, records []json.RawMessage) {
	ids := make([]string, len(batch))
	for i, msg := range batch {
		ids[i] = msg.MessageID
	}
	res, err := s.InvokeContext(ctx, mappingFunction(cfg), recordsEvent(records), false, InvokeOptions{})
	if ctx.Err() != nil {
		return
	}
	failed := ids
	if err == nil && res.FunctionError == "" {
		failed = nil
		if slices.Contains(cfg.FunctionResponseTypes, "ReportBatchItemFailures") {
			var ok bool
			if failed, ok = batchItemFailures(res.Payload, ids); !ok {
				failed = ids
			}
		}
	}
	if len(failed) == 0 {
		s.setResult(m, "OK")
	} else {
		s.setResult(m, "PROBLEM: Function call failed")
	}
	for _, msg := range batch {
		if !slices.Contains(failed, msg.MessageID) {
			_ = s.cfg.SQS.Delete(queue, msg.Receipt)
		}
	}
}

// queueRecord is one record of an SQS event, as Lambda builds it.
func (s *Service) queueRecord(queueARN string, msg sqs.Received) map[string]any {
	ms := func(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }
	attrs := map[string]string{
		"ApproximateReceiveCount":          strconv.Itoa(msg.ReceiveCount),
		"SentTimestamp":                    ms(msg.SentAt),
		"SenderId":                         s.identity.Account,
		"ApproximateFirstReceiveTimestamp": ms(msg.FirstReceivedAt),
	}
	if msg.GroupID != "" {
		attrs["MessageGroupId"] = msg.GroupID
		attrs["MessageDeduplicationId"] = msg.DeduplicationID
		attrs["SequenceNumber"] = msg.SequenceNumber
	}
	if msg.TraceHeader != "" {
		attrs["AWSTraceHeader"] = msg.TraceHeader
	}
	if msg.DeadLetterSource != "" {
		attrs["DeadLetterQueueSourceArn"] = msg.DeadLetterSource
	}
	messageAttributes := map[string]any{}
	for name, a := range msg.Attributes {
		v := map[string]any{"dataType": a.DataType, "stringListValues": []string{}, "binaryListValues": []string{}}
		if a.StringValue != nil {
			v["stringValue"] = *a.StringValue
		}
		if a.BinaryValue != nil {
			v["binaryValue"] = base64.StdEncoding.EncodeToString(a.BinaryValue)
		}
		messageAttributes[name] = v
	}
	record := map[string]any{
		"messageId":         msg.MessageID,
		"receiptHandle":     msg.Receipt,
		"body":              msg.Body,
		"attributes":        attrs,
		"messageAttributes": messageAttributes,
		"md5OfBody":         msg.MD5OfBody,
		"eventSource":       "aws:sqs",
		"eventSourceARN":    queueARN,
		"awsRegion":         s.identity.Region,
	}
	if len(msg.Attributes) > 0 {
		record["md5OfMessageAttributes"] = md5OfAttributes(msg.Attributes)
	}
	return record
}

// md5OfAttributes is SQS's MD5OfMessageAttributes: over the attributes
// sorted by name, each as length-prefixed name, data type and value, with a
// transport-type byte before the value.
func md5OfAttributes(attrs map[string]sqs.MessageAttribute) string {
	h := md5.New() //nolint:gosec
	field := func(b []byte) {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(b))) //nolint:gosec // bounded by the message size limit
		_, _ = h.Write(size[:])
		_, _ = h.Write(b)
	}
	for _, name := range slices.Sorted(maps.Keys(attrs)) {
		a := attrs[name]
		field([]byte(name))
		field([]byte(a.DataType))
		if a.BinaryValue != nil {
			_, _ = h.Write([]byte{2})
			field(a.BinaryValue)
		} else {
			_, _ = h.Write([]byte{1})
			v := ""
			if a.StringValue != nil {
				v = *a.StringValue
			}
			field([]byte(v))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}
