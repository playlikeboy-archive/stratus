package events

import (
	"context"
	"strings"
	"time"
)

// Schedule is a parsed rate(...) or cron(...) expression, for other
// schedulers of the emulator such as EventBridge Scheduler.
type Schedule interface {
	// Next is the first time the schedule fires strictly after t.
	Next(t time.Time) time.Time
}

type exportedSchedule struct{ s schedule }

func (e exportedSchedule) Next(t time.Time) time.Time { return e.s.next(t) }

// ParseSchedule reads a rate(...) or cron(...) expression; a cron
// expression is read in loc (nil: UTC). The error is a ValidationException.
func ParseSchedule(expr string, loc *time.Location) (Schedule, error) {
	s, err := parseRuleSchedule(expr)
	if err != nil {
		return nil, err
	}
	if c, ok := s.(*cronSchedule); ok && loc != nil {
		c.loc = loc
	}
	return exportedSchedule{s}, nil
}

// Deliver hands a delivery to the target type registered for the service of
// its TargetARN, for other services that invoke EventBridge's targets, such
// as EventBridge Scheduler. delivered is false when no target type is
// registered for it: the delivery is then dropped, as for an unknown target.
func (s *Service) Deliver(ctx context.Context, d Delivery) (delivered bool, err error) {
	service, _ := arnParts(d.TargetARN)
	fn := s.targetFunc(service)
	if fn == nil {
		return false, nil
	}
	return true, fn(ctx, d)
}

// IsBusARN reports whether an ARN names an event bus.
func IsBusARN(arn string) bool {
	service, resource := arnParts(arn)
	return service == "events" && strings.HasPrefix(resource, "event-bus/")
}
