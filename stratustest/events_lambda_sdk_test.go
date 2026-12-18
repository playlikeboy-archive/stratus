package stratustest_test

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

// An EventBridge rule with a Lambda function as its target invokes the
// function with the event.
func TestSDKEventBridgeInvokesLambda(t *testing.T) {
	fn := newFakeRuntime(t, nil)
	srv := stratustest.Start(t, stratustest.WithManifest(fmt.Sprintf(`
lambda:
  functions:
    - name: on-order
      endpoint: %s
`, fn.URL)))
	ctx := t.Context()
	bus := newEventsClient(srv)

	if _, err := bus.PutRule(ctx, &eventbridge.PutRuleInput{
		Name: aws.String("orders"), EventPattern: aws.String(`{"source":["shop"],"detail-type":["OrderPlaced"]}`),
	}); err != nil {
		t.Fatalf("PutRule: %v", err)
	}
	out, err := bus.PutTargets(ctx, &eventbridge.PutTargetsInput{Rule: aws.String("orders"), Targets: []ebtypes.Target{{
		Id: aws.String("fn"), Arn: aws.String("arn:aws:lambda:eu-central-1:000000000000:function:on-order"),
	}}})
	if err != nil || out.FailedEntryCount != 0 {
		t.Fatalf("PutTargets: %v, %+v", err, out)
	}
	put, err := bus.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{
		{Source: aws.String("shop"), DetailType: aws.String("OrderPlaced"), Detail: aws.String(`{"id":"o-1"}`)},
		{Source: aws.String("shop"), DetailType: aws.String("OrderCancelled"), Detail: aws.String(`{"id":"o-2"}`)},
	}})
	if err != nil || put.FailedEntryCount != 0 {
		t.Fatalf("PutEvents: %v, %+v", err, put)
	}

	waitFor(t, "the event at the function", func() bool { return len(fn.received()) > 0 })
	got := fn.received()
	if len(got) != 1 {
		t.Fatalf("the function got %d events, want 1: %v", len(got), got)
	}
	e := got[0]
	if e["source"] != "shop" || e["detail-type"] != "OrderPlaced" || e["detail"].(map[string]any)["id"] != "o-1" {
		t.Errorf("event = %v", e)
	}
}
