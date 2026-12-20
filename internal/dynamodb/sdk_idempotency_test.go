package dynamodb

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A ClientRequestToken makes TransactWriteItems idempotent for ten minutes.
func TestTransactWriteItemsIdempotency(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	h.put(t, "orders", map[string]types.AttributeValue{"customer": str("c"), "order": str("counter"), "n": num("0")})
	increment := func(token string, by string) (*sdk.TransactWriteItemsOutput, error) {
		return h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
			ClientRequestToken: aws.String(token),
			TransactItems: []types.TransactWriteItem{{Update: &types.Update{
				TableName: aws.String("orders"), Key: orderKey("c", "counter"),
				UpdateExpression:          aws.String("ADD n :by"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":by": num(by)},
			}}},
			ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
		})
	}
	counter := func() string {
		t.Helper()
		out, err := h.client.GetItem(ctx, &sdk.GetItemInput{TableName: aws.String("orders"), Key: orderKey("c", "counter")})
		if err != nil {
			t.Fatalf("GetItem: %v", err)
		}
		return getN(t, out.Item, "n")
	}

	first, err := increment("token-1", "1")
	if err != nil {
		t.Fatalf("TransactWriteItems: %v", err)
	}
	if cc := first.ConsumedCapacity[0]; cc.WriteCapacityUnits == nil || *cc.WriteCapacityUnits != 2 || cc.ReadCapacityUnits != nil {
		t.Errorf("first call consumed %+v, want 2 write units", cc)
	}

	// The same request again changes nothing, and reports read capacity.
	h.clock.Advance(9 * time.Minute)
	again, err := increment("token-1", "1")
	if err != nil {
		t.Fatalf("repeated TransactWriteItems: %v", err)
	}
	if got := counter(); got != "1" {
		t.Errorf("counter after the repeated request = %s, want 1", got)
	}
	if cc := again.ConsumedCapacity[0]; cc.ReadCapacityUnits == nil || *cc.ReadCapacityUnits != 2 || cc.WriteCapacityUnits != nil {
		t.Errorf("repeated call consumed %+v, want 2 read units and no write units", cc)
	}

	// The token on a request with other parameters.
	_, err = increment("token-1", "5")
	var mismatch *types.IdempotentParameterMismatchException
	if !errors.As(err, &mismatch) || mismatch.ErrorMessage() == "" {
		t.Fatalf("changed request = %v, want IdempotentParameterMismatchException with a message", err)
	}
	if got := counter(); got != "1" {
		t.Errorf("counter after the mismatch = %s, want 1", got)
	}

	// Another token is another request.
	if _, err := increment("token-2", "1"); err != nil {
		t.Fatalf("TransactWriteItems with another token: %v", err)
	}
	if got := counter(); got != "2" {
		t.Errorf("counter = %s, want 2", got)
	}

	// Ten minutes after the first request completed its token is forgotten:
	// the request is a new one, and so may be a different one.
	h.clock.Advance(time.Minute)
	if _, err := increment("token-1", "5"); err != nil {
		t.Fatalf("TransactWriteItems after the window: %v", err)
	}
	if got := counter(); got != "7" {
		t.Errorf("counter after the window = %s, want 7", got)
	}
}

// A cancelled transaction does not use its token up.
func TestTransactWriteItemsTokenOfFailedRequest(t *testing.T) {
	h := start(t)
	h.createOrders(t)
	ctx := t.Context()
	put := func() error {
		_, err := h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
			ClientRequestToken: aws.String("t"),
			TransactItems: []types.TransactWriteItem{{Put: &types.Put{
				TableName: aws.String("orders"), Item: order("c", "2", "", ""),
				ConditionExpression: aws.String("attribute_exists(customer)"),
			}}},
		})
		return err
	}
	var cancelled *types.TransactionCanceledException
	if err := put(); !errors.As(err, &cancelled) {
		t.Fatalf("TransactWriteItems = %v, want TransactionCanceledException", err)
	}
	h.put(t, "orders", order("c", "2", "", ""))
	if err := put(); err != nil {
		t.Fatalf("the request again, now that its condition holds: %v", err)
	}

	_, err := h.client.TransactWriteItems(ctx, &sdk.TransactWriteItemsInput{
		ClientRequestToken: aws.String("0123456789012345678901234567890123456"),
		TransactItems:      []types.TransactWriteItem{{Put: &types.Put{TableName: aws.String("orders"), Item: order("c", "3", "", "")}}},
	})
	wantAPIError(t, err, "ValidationException", "clientRequestToken")
}
