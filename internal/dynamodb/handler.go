package dynamodb

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
	"github.com/stratus-emulator/stratus/internal/dynamodb/expr"
)

const (
	targetPrefix = "DynamoDB_20120810."
	contentType  = "application/x-amz-json-1.0"

	// maxRequestBytes is DynamoDB's request size limit.
	maxRequestBytes = 16 << 20
)

type operation func(s *Service, body []byte) (any, error)

var operations = map[string]operation{
	"CreateTable":        op((*Service).createTableOp),
	"DeleteTable":        op((*Service).deleteTableOp),
	"DescribeTable":      op((*Service).describeTableOp),
	"ListTables":         op((*Service).listTablesOp),
	"UpdateTimeToLive":   op((*Service).updateTimeToLiveOp),
	"DescribeTimeToLive": op((*Service).describeTimeToLiveOp),
	"PutItem":            op((*Service).putItemOp),
	"GetItem":            op((*Service).getItemOp),
	"UpdateItem":         op((*Service).updateItemOp),
	"DeleteItem":         op((*Service).deleteItemOp),
	"Query":              op((*Service).queryOp),
	"Scan":               op((*Service).scanOp),
	"BatchGetItem":       op((*Service).batchGetItemOp),
	"BatchWriteItem":     op((*Service).batchWriteItemOp),
	"TransactWriteItems": transactWriteItems,
	"TransactGetItems":   op((*Service).transactGetItemsOp),
	"UpdateTable":        op((*Service).updateTableOp),
	"TagResource":        op((*Service).tagResourceOp),
	"UntagResource":      op((*Service).untagResourceOp),
	"ListTagsOfResource": op((*Service).listTagsOfResourceOp),
}

// op adapts a typed operation: it decodes the request body into In. An
// invalid attribute value is a ValidationException, other bad JSON a
// SerializationException.
func op[In any](fn func(*Service, In) (any, error)) operation {
	return func(s *Service, body []byte) (any, error) {
		in, err := decode[In](body)
		if err != nil {
			return nil, err
		}
		return fn(s, in)
	}
}

func decode[In any](body []byte) (In, error) {
	var in In
	if len(body) > 0 {
		if err := json.Unmarshal(body, &in); err != nil {
			var invalid *attr.ValidationError
			if errors.As(err, &invalid) {
				return in, errValidation("%s", invalid.Message)
			}
			return in, errSerialization(err)
		}
	}
	return in, nil
}

// transactWriteItems also takes the request as it was sent, which tells one
// use of a ClientRequestToken from another.
func transactWriteItems(s *Service, body []byte) (any, error) {
	in, err := decode[transactWriteItemsInput](body)
	if err != nil {
		return nil, err
	}
	var request [sha256.Size]byte
	if in.ClientRequestToken != nil {
		if request, err = requestFingerprint(body); err != nil {
			return nil, errSerialization(err)
		}
	}
	return s.transactWriteItemsOp(in, request)
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	out, err := s.serve(w, r)
	if err != nil {
		writeError(w, asAPIError(err))
		return
	}
	awsapi.WriteJSON(w, contentType, http.StatusOK, out)
}

func (s *Service) serve(w http.ResponseWriter, r *http.Request) (any, error) {
	target := r.Header.Get("X-Amz-Target")
	if target == "" {
		return nil, &apiError{
			status:    http.StatusBadRequest,
			namespace: namespace,
			code:      "UnknownOperationException",
			message:   "stratus speaks only the DynamoDB JSON protocol: the request has no X-Amz-Target header.",
		}
	}
	name := strings.TrimPrefix(target, targetPrefix)
	handle, ok := operations[name]
	if !ok {
		return nil, errUnknownOperation(name)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		return nil, errValidation("The request body could not be read or is too large.")
	}
	if s.authz != nil {
		if err := s.authorize(r, authorizations, name, body); err != nil {
			return nil, err
		}
	}
	if s.faults != nil {
		if err := s.fault(r, "dynamodb", authorizations, name, body); err != nil {
			return nil, err
		}
	}
	return handle(s, body)
}

// expressionInput holds the placeholders every expression-taking request has.
type expressionInput struct {
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]attr.Value
}

// context checks the placeholders and returns their context. used tells
// whether the request has any expression at all, as DynamoDB rejects
// placeholders without one.
func (in expressionInput) context(used bool) (*expr.Context, error) {
	names, values := in.ExpressionAttributeNames, in.ExpressionAttributeValues
	switch {
	case names != nil && len(names) == 0:
		return nil, errValidation("ExpressionAttributeNames must not be empty")
	case values != nil && len(values) == 0:
		return nil, errValidation("ExpressionAttributeValues must not be empty")
	case names != nil && !used:
		return nil, errValidation("ExpressionAttributeNames can only be specified when using expressions")
	case values != nil && !used:
		return nil, errValidation("ExpressionAttributeValues can only be specified when using expressions")
	}
	return expr.NewContext(names, values), nil
}

// parseProjection parses an optional ProjectionExpression.
func parseProjection(s string, ctx *expr.Context) ([]expr.Path, error) {
	if s == "" {
		return nil, nil
	}
	return expr.ParseProjection(s, ctx)
}

// parseCondition parses an optional condition or filter expression.
func parseCondition(kind, s string, ctx *expr.Context) (*expr.Condition, error) {
	if s == "" {
		return nil, nil
	}
	return expr.ParseCondition(kind, s, ctx)
}

// project applies a parsed projection, or returns the item when there is none.
func project(item attr.Item, paths []expr.Path) attr.Item {
	if paths == nil || item == nil {
		return item
	}
	return expr.Project(item, paths)
}

type empty struct{}
