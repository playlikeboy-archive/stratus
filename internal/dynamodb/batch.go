package dynamodb

import (
	"maps"
	"slices"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

const (
	maxBatchGetKeys    = 100
	maxBatchWriteItems = 25
)

// keyID identifies the item of key within its table.
func (t *table) keyID(key attr.Item) string {
	id := encodeKey(key[t.spec.PartitionKey.Name])
	if sk := t.spec.SortKey; sk != nil {
		id += "\x00" + encodeKey(key[sk.Name])
	}
	return id
}

type keysAndAttributes struct {
	expressionInput
	legacyInput
	Keys                 []attr.Item
	ProjectionExpression string
	ConsistentRead       bool
}

type batchGetItemInput struct {
	capacityInput
	RequestItems map[string]keysAndAttributes
}

type batchGetItemOutput struct {
	Responses        map[string][]attr.Item
	UnprocessedKeys  map[string]unprocessedKeys
	ConsumedCapacity []consumedCapacity `json:",omitempty"`
}

// unprocessedKeys are the keys of one table a BatchGetItem did not read,
// with what the request said about reading them: a KeysAndAttributes to
// send again.
type unprocessedKeys struct {
	Keys                     []attr.Item
	ProjectionExpression     string            `json:",omitempty"`
	ExpressionAttributeNames map[string]string `json:",omitempty"`
	AttributesToGet          []string          `json:",omitempty"`
	ConsistentRead           bool              `json:",omitempty"`
}

// batchGetItemOp reads every key. With capacity enforced, a key whose table
// has no read capacity left is returned in UnprocessedKeys, and the request
// fails only when no key at all could be read.
func (s *Service) batchGetItemOp(in batchGetItemInput) (any, error) {
	capMode, err := in.wantCapacity()
	if err != nil {
		return nil, err
	}
	if err := checkBatchGetSize(in.RequestItems); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ct := newCapacityTracker()
	out := batchGetItemOutput{Responses: map[string][]attr.Item{}, UnprocessedKeys: map[string]unprocessedKeys{}}
	if err := s.checkBatchTables(slices.Collect(maps.Keys(in.RequestItems))); err != nil {
		return nil, err
	}
	read := 0
	var throttled []throttlingReason
	// Responses names each table as the request did, by name or by ARN.
	for _, ref := range slices.Sorted(maps.Keys(in.RequestItems)) {
		req := in.RequestItems[ref]
		items, unread, reasons, err := s.batchGetTable(ref, req, ct)
		if err != nil {
			return nil, err
		}
		out.Responses[ref] = items
		read += len(req.Keys) - len(unread)
		if len(unread) > 0 {
			throttled = append(throttled, reasons...)
			out.UnprocessedKeys[ref] = unprocessedKeys{
				Keys: unread, ProjectionExpression: req.ProjectionExpression,
				ExpressionAttributeNames: req.ExpressionAttributeNames, AttributesToGet: req.AttributesToGet,
				ConsistentRead: req.ConsistentRead,
			}
		}
	}
	if read == 0 && throttled != nil {
		return nil, errThroughputExceeded(throttled)
	}
	out.ConsumedCapacity = ct.list(capMode)
	return out, nil
}

func checkBatchGetSize(requests map[string]keysAndAttributes) error {
	if len(requests) == 0 {
		return errValidation("1 validation error detected: Value null at 'requestItems' failed to satisfy " +
			"constraint: Member must have length greater than or equal to 1")
	}
	total := 0
	for _, req := range requests {
		if len(req.Keys) == 0 {
			return errValidation("1 validation error detected: Value null at 'requestItems.member.keys' " +
				"failed to satisfy constraint: Member must have length greater than or equal to 1")
		}
		total += len(req.Keys)
	}
	if total > maxBatchGetKeys {
		return errValidation("Too many items requested for the BatchGetItem call")
	}
	return nil
}

// checkBatchTables resolves the tables a batch names, each by its name or its
// ARN, and rejects a batch that names one table twice, by both; the caller
// holds the lock.
func (s *Service) checkBatchTables(refs []string) error {
	slices.Sort(refs)
	seen := map[*table]bool{}
	for _, ref := range refs {
		t, err := s.table(ref)
		if err != nil {
			return err
		}
		if seen[t] {
			return errValidation("One or more parameter values were invalid: The table %s is named more than "+
				"once in RequestItems, by its name and by its ARN", t.spec.Name)
		}
		seen[t] = true
	}
	return nil
}

// batchGetTable reads the keys of one table of a BatchGetItem. unread are
// the keys the table had no read capacity left for, reasons why.
func (s *Service) batchGetTable(name string, req keysAndAttributes, ct *capacityTracker) (items, unread []attr.Item, reasons []throttlingReason, err error) {
	if err := checkMixed(req.used(paramAttributesToGet),
		expressionParam{"ProjectionExpression", req.ProjectionExpression != ""}); err != nil {
		return nil, nil, nil, err
	}
	ctx, err := req.context(req.ProjectionExpression != "")
	if err != nil {
		return nil, nil, nil, err
	}
	paths, err := req.projection(req.ProjectionExpression, ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, nil, nil, err
	}
	t, err := s.table(name)
	if err != nil {
		return nil, nil, nil, err
	}
	ct.named(t, name)
	seen := map[string]bool{}
	for _, key := range req.Keys {
		if err := t.checkKey(key); err != nil {
			return nil, nil, nil, err
		}
		id := t.keyID(key)
		if seen[id] {
			return nil, nil, nil, errValidation("Provided list of item keys contains duplicates")
		}
		seen[id] = true
	}
	items = []attr.Item{}
	for _, key := range req.Keys {
		item := t.get(key)
		if s.capacity {
			one := newCapacityTracker()
			one.addRead(t, nil, attr.ItemSize(item), req.ConsistentRead, 1.0)
			if reasons = s.consume(one); reasons != nil {
				unread = append(unread, key)
				continue
			}
		}
		ct.addRead(t, nil, attr.ItemSize(item), req.ConsistentRead, 1.0)
		if item != nil {
			items = append(items, project(item, paths))
		}
	}
	return items, unread, reasons, nil
}

type putRequest struct {
	Item attr.Item
}

type deleteRequest struct {
	Key attr.Item
}

type writeRequest struct {
	PutRequest    *putRequest    `json:",omitempty"`
	DeleteRequest *deleteRequest `json:",omitempty"`
}

type batchWriteItemInput struct {
	capacityInput
	RequestItems map[string][]writeRequest
}

type batchWriteItemOutput struct {
	UnprocessedItems map[string][]writeRequest
	ConsumedCapacity []consumedCapacity `json:",omitempty"`
}

// batchWriteItemOp checks every request before applying any, so a batch
// with an invalid request changes nothing. With capacity enforced, a write
// whose table or index has no write capacity left is returned in
// UnprocessedItems, and the request fails only when no write at all could
// be made.
func (s *Service) batchWriteItemOp(in batchWriteItemInput) (any, error) {
	capMode, err := in.wantCapacity()
	if err != nil {
		return nil, err
	}
	total := 0
	for _, reqs := range in.RequestItems {
		total += len(reqs)
	}
	if total < 1 || total > maxBatchWriteItems {
		return nil, errValidation("1 validation error detected: Value at 'requestItems' failed to satisfy "+
			"constraint: Map value must satisfy constraint: [Member must have length less than or equal to %d, "+
			"Member must have length greater than or equal to 1]", maxBatchWriteItems)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ct := newCapacityTracker()
	type batchWrite struct {
		t   *table
		ref string
		req writeRequest
		w   write
	}
	var writes []batchWrite
	if err := s.checkBatchTables(slices.Collect(maps.Keys(in.RequestItems))); err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(in.RequestItems)) {
		reqs := in.RequestItems[name]
		t, err := s.table(name)
		if err != nil {
			return nil, err
		}
		ct.named(t, name)
		seen := map[string]bool{}
		for _, req := range reqs {
			w, err := t.prepareBatchWrite(req)
			if err != nil {
				return nil, err
			}
			id := t.keyID(w.key)
			if seen[id] {
				return nil, errValidation("Provided list of item keys contains duplicates")
			}
			seen[id] = true
			writes = append(writes, batchWrite{t: t, ref: name, req: req, w: w})
		}
	}
	unprocessed := map[string][]writeRequest{}
	var throttled []throttlingReason
	for _, bw := range writes {
		if s.capacity {
			one := newCapacityTracker()
			one.addWrite(bw.t, bw.w, 1.0)
			if reasons := s.consume(one); reasons != nil {
				throttled = append(throttled, reasons...)
				unprocessed[bw.ref] = append(unprocessed[bw.ref], bw.req)
				continue
			}
		}
		ct.addWrite(bw.t, bw.w, 1.0)
		bw.w.apply(s)
	}
	if throttled != nil && len(ct.order) == 0 {
		return nil, errThroughputExceeded(throttled)
	}
	return batchWriteItemOutput{
		UnprocessedItems: unprocessed,
		ConsumedCapacity: ct.list(capMode),
	}, nil
}

func (t *table) prepareBatchWrite(req writeRequest) (write, error) {
	switch {
	case (req.PutRequest == nil) == (req.DeleteRequest == nil):
		return write{}, errValidation("A WriteRequest must contain exactly one of PutRequest and DeleteRequest")
	case req.PutRequest != nil:
		return t.preparePut(req.PutRequest.Item, nil)
	default:
		return t.prepareDelete(req.DeleteRequest.Key, nil)
	}
}
