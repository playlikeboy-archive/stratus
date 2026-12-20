package server

import (
	"context"

	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/lambda"
)

// wireEventsToLambda makes Lambda functions a target of EventBridge rules
// and Scheduler schedules. A function is invoked asynchronously with the
// target's input, as EventBridge does, so its retries and destinations
// apply; a function that does not exist fails the delivery, which sends
// the event to the target's dead-letter queue.
func wireEventsToLambda(a *account) {
	a.targets.EventBridge.RegisterTarget("lambda", func(ctx context.Context, d events.Delivery) error {
		_, err := a.peer(d.TargetARN).targets.Lambda.InvokeContext(ctx, d.TargetARN, []byte(d.Input), true, lambda.InvokeOptions{})
		return err
	})
}
