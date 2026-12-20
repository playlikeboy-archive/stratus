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
	UnprocessedKeys  map[string]keysAndAttributes
	ConsumedCapacity []consumedCapacity `json:",omitempty"`
}

// batchGetItemOp reads every key; nothing is ever left unprocessed.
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
	out := batchGetItemOutput{Responses: map[string][]attr.Item{}, UnprocessedKeys: map[string]keysAndAttributes{}}
	if err := s.checkBatchTables(slices.Collect(maps.Keys(in.RequestItems))); err != nil {
		return nil, err
	}
	// Responses names each table as the request did, by name or by ARN.
	for ref, req := range in.RequestItems {
		items, err := s.batchGetTable(ref, req, ct)
		if err != nil {
			return nil, err
		}
		out.Responses[ref] = items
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

func (s *Service) batchGetTable(name string, req keysAndAttributes, ct *capacityTracker) ([]attr.Item, error) {
	if err := checkMixed(req.used(paramAttributesToGet),
		expressionParam{"ProjectionExpression", req.ProjectionExpression != ""}); err != nil {
		return nil, err
	}
	ctx, err := req.context(req.ProjectionExpression != "")
	if err != nil {
		return nil, err
	}
	paths, err := req.projection(req.ProjectionExpression, ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, err
	}
	t, err := s.table(name)
	if err != nil {
		return nil, err
	}
	ct.named(t, name)
	seen := map[string]bool{}
	items := []attr.Item{}
	for _, key := range req.Keys {
		if err := t.checkKey(key); err != nil {
			return nil, err
		}
		id := t.keyID(key)
		if seen[id] {
			return nil, errValidation("Provided list of item keys contains duplicates")
		}
		seen[id] = true
		item := t.get(key)
		ct.addRead(t, nil, attr.ItemSize(item), req.ConsistentRead, 1.0)
		if item != nil {
			items = append(items, project(item, paths))
		}
	}
	return items, nil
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

// batchWriteItemOp checks every request before applying any, so the batch is
// applied whole or not at all; nothing is ever left unprocessed.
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
	var writes []write
	if err := s.checkBatchTables(slices.Collect(maps.Keys(in.RequestItems))); err != nil {
		return nil, err
	}
	for name, reqs := range in.RequestItems {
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
			writes = append(writes, w)
			ct.addWrite(t, w, 1.0)
		}
	}
	for _, w := range writes {
		w.apply(s)
	}
	return batchWriteItemOutput{
		UnprocessedItems: map[string][]writeRequest{},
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
