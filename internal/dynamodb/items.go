package dynamodb

import (
	"slices"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
	"github.com/stratus-emulator/stratus/internal/dynamodb/expr"
)

// attributesOutput is the response of the single-item writes.
type attributesOutput struct {
	Attributes       attr.Item         `json:",omitempty"`
	ConsumedCapacity *consumedCapacity `json:",omitempty"`
}

// writeOptions are the parameters PutItem, UpdateItem and DeleteItem share.
type writeOptions struct {
	expressionInput
	legacyInput
	capacityInput
	TableName                           string
	ConditionExpression                 string
	ReturnValues                        string
	ReturnValuesOnConditionCheckFailure string
}

// parse checks the shared parameters and parses the condition, from
// ConditionExpression or Expected. allowed are the ReturnValues the operation
// accepts, legacy the legacy parameters it has; update is the request's
// UpdateExpression, if any.
func (o writeOptions) parse(allowed, legacy []string, update string) (*expr.Context, *expr.Condition, string, error) {
	if err := checkMixed(o.used(legacy...), expressionParam{"ConditionExpression", o.ConditionExpression != ""},
		expressionParam{"UpdateExpression", update != ""}); err != nil {
		return nil, nil, "", err
	}
	capMode, err := o.wantCapacity()
	if err != nil {
		return nil, nil, "", err
	}
	if o.ReturnValues != "" && !slices.Contains(allowed, o.ReturnValues) {
		return nil, nil, "", errValidation("Return values set to invalid value")
	}
	if err := checkReturnOnFailure(o.ReturnValuesOnConditionCheckFailure); err != nil {
		return nil, nil, "", err
	}
	ctx, err := o.context(update != "" || o.ConditionExpression != "")
	if err != nil {
		return nil, nil, "", err
	}
	if o.ConditionExpression == "" {
		cond, err := o.expected()
		return ctx, cond, capMode, err
	}
	cond, err := parseCondition("ConditionExpression", o.ConditionExpression, ctx)
	return ctx, cond, capMode, err
}

// writeLegacy are the legacy parameters of PutItem and DeleteItem; UpdateItem
// also has AttributeUpdates.
var writeLegacy = []string{paramExpected, paramConditionalOperator}

// singleWriteCapacity is the ConsumedCapacity of one write to t, which the
// request named ref.
func singleWriteCapacity(mode string, t *table, ref string, w write) *consumedCapacity {
	if mode == "" {
		return nil
	}
	ct := newCapacityTracker()
	ct.named(t, ref)
	ct.addWrite(t, w, 1.0)
	return ct.single(mode)
}

type putItemInput struct {
	writeOptions
	Item attr.Item
}

func (s *Service) putItemOp(in putItemInput) (any, error) {
	ctx, cond, capMode, err := in.parse([]string{"NONE", "ALL_OLD"}, writeLegacy, "")
	if err != nil {
		return nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	if in.Item == nil {
		return nil, errValidation("1 validation error detected: Value null at 'item' failed to satisfy " +
			"constraint: Member must not be null")
	}
	w, err := t.preparePut(in.Item, cond)
	if err != nil {
		return nil, asConditionalCheckFailed(err, in.ReturnValuesOnConditionCheckFailure)
	}
	if err := s.consumeWrite(t, w); err != nil {
		return nil, err
	}
	w.apply(s)
	out := attributesOutput{ConsumedCapacity: singleWriteCapacity(capMode, t, in.TableName, w)}
	if in.ReturnValues == "ALL_OLD" {
		out.Attributes = w.old
	}
	return out, nil
}

type deleteItemInput struct {
	writeOptions
	Key attr.Item
}

func (s *Service) deleteItemOp(in deleteItemInput) (any, error) {
	ctx, cond, capMode, err := in.parse([]string{"NONE", "ALL_OLD"}, writeLegacy, "")
	if err != nil {
		return nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	w, err := t.prepareDelete(in.Key, cond)
	if err != nil {
		return nil, asConditionalCheckFailed(err, in.ReturnValuesOnConditionCheckFailure)
	}
	if err := s.consumeWrite(t, w); err != nil {
		return nil, err
	}
	w.apply(s)
	out := attributesOutput{ConsumedCapacity: singleWriteCapacity(capMode, t, in.TableName, w)}
	if in.ReturnValues == "ALL_OLD" {
		out.Attributes = w.old
	}
	return out, nil
}

type updateItemInput struct {
	writeOptions
	Key              attr.Item
	UpdateExpression string
}

func (s *Service) updateItemOp(in updateItemInput) (any, error) {
	ctx, cond, capMode, err := in.parse([]string{"NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW"},
		append([]string{paramAttributeUpdates}, writeLegacy...), in.UpdateExpression)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	upd, err := t.parseUpdate(in.UpdateExpression, ctx)
	if upd == nil && err == nil {
		upd, err = t.attributeUpdates(in.AttributeUpdates)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, err
	}
	w, err := t.prepareUpdate(in.Key, upd, cond)
	if err != nil {
		return nil, asConditionalCheckFailed(err, in.ReturnValuesOnConditionCheckFailure)
	}
	if err := s.consumeWrite(t, w); err != nil {
		return nil, err
	}
	w.apply(s)
	return attributesOutput{
		Attributes:       updateReturnValues(in.ReturnValues, w, upd),
		ConsumedCapacity: singleWriteCapacity(capMode, t, in.TableName, w),
	}, nil
}

// updateReturnValues picks what UpdateItem returns. UPDATED_OLD and
// UPDATED_NEW return only the paths the update wrote.
func updateReturnValues(rv string, w write, upd *expr.Update) attr.Item {
	var item attr.Item
	switch rv {
	case "ALL_OLD":
		item = w.old
	case "ALL_NEW":
		item = w.new
	case "UPDATED_OLD":
		if upd != nil && w.old != nil {
			item = expr.Project(w.old, upd.Paths())
		}
	case "UPDATED_NEW":
		if upd != nil {
			item = expr.Project(w.new, upd.Paths())
		}
	}
	if len(item) == 0 {
		return nil
	}
	return item
}

type getItemInput struct {
	expressionInput
	legacyInput
	capacityInput
	TableName            string
	Key                  attr.Item
	ProjectionExpression string
	ConsistentRead       bool
}

type getItemOutput struct {
	Item             *attr.Item        `json:",omitempty"`
	ConsumedCapacity *consumedCapacity `json:",omitempty"`
}

func (s *Service) getItemOp(in getItemInput) (any, error) {
	if err := checkMixed(in.used(paramAttributesToGet),
		expressionParam{"ProjectionExpression", in.ProjectionExpression != ""}); err != nil {
		return nil, err
	}
	capMode, err := in.wantCapacity()
	if err != nil {
		return nil, err
	}
	ctx, err := in.context(in.ProjectionExpression != "")
	if err != nil {
		return nil, err
	}
	paths, err := in.projection(in.ProjectionExpression, ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.CheckUnused(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.table(in.TableName)
	if err != nil {
		return nil, err
	}
	if err := t.checkKey(in.Key); err != nil {
		return nil, err
	}
	item := t.get(in.Key)
	if err := s.consumeRead(t, nil, attr.ItemSize(item), in.ConsistentRead); err != nil {
		return nil, err
	}
	var cc *consumedCapacity
	if capMode != "" {
		ct := newCapacityTracker()
		ct.named(t, in.TableName)
		ct.addRead(t, nil, attr.ItemSize(item), in.ConsistentRead, 1.0)
		cc = ct.single(capMode)
	}
	if item == nil {
		return getItemOutput{ConsumedCapacity: cc}, nil
	}
	// A found item is returned even when the projection leaves it empty.
	proj := project(item, paths)
	return getItemOutput{Item: &proj, ConsumedCapacity: cc}, nil
}
