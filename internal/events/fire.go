package events

import (
	"encoding/json"
	"time"
)

// Scheduled rules fire only when asked: RunDueSchedules fires those whose
// time has come, and FireSchedules fires every one at once. The emulator
// calls RunDueSchedules on a ticker when it is started with a schedule
// interval, so that a test sees nothing it did not ask for.

// RunDueSchedules fires each enabled scheduled rule whose next time is not
// after now, once, with that time as the event's time, and moves the rule to
// its next time after now: missed times are not caught up. It returns how
// many rules fired.
func (s *Service) RunDueSchedules() int {
	now := s.clock.Now()
	s.mu.Lock()
	var jobs []job
	fired := 0
	for _, b := range sortedBuses(s.buses) {
		for _, r := range sortedRules(b.rules) {
			if r.sched == nil || !r.enabled() || r.next.IsZero() || r.next.After(now) {
				continue
			}
			ev, err := s.scheduledEvent(r, r.next)
			if err != nil {
				continue
			}
			for r.next = r.sched.next(r.next); !r.next.IsZero() && !r.next.After(now); {
				r.next = r.sched.next(r.next)
			}
			jobs = append(jobs, s.jobsLocked(ev, r)...)
			fired++
		}
	}
	s.mu.Unlock()
	s.deliver(jobs, map[string]bool{})
	return fired
}

// FireSchedules fires every enabled scheduled rule now, whether its time has
// come or not, and leaves its next time as it is. It returns how many rules
// fired.
func (s *Service) FireSchedules() int {
	return s.fire(func(*rule) bool { return true })
}

// FireRule fires one enabled scheduled rule of the default bus now; it
// reports whether there was such a rule.
func (s *Service) FireRule(name string) bool {
	return s.fire(func(r *rule) bool { return r.name == name }) > 0
}

func (s *Service) fire(want func(*rule) bool) int {
	now := s.clock.Now()
	s.mu.Lock()
	var jobs []job
	fired := 0
	for _, b := range sortedBuses(s.buses) {
		for _, r := range sortedRules(b.rules) {
			if r.sched == nil || !r.enabled() || !want(r) {
				continue
			}
			ev, err := s.scheduledEvent(r, now)
			if err != nil {
				continue
			}
			jobs = append(jobs, s.jobsLocked(ev, r)...)
			fired++
		}
	}
	s.mu.Unlock()
	s.deliver(jobs, map[string]bool{})
	return fired
}

// scheduledEvent is the event a scheduled rule sends its targets.
func (s *Service) scheduledEvent(r *rule, at time.Time) (*event, error) {
	return s.newEvent("aws.events", "Scheduled Event", json.RawMessage(`{}`), []string{r.arn}, at)
}

// NextFire is when a scheduled rule of the default bus fires next; zero when
// it is disabled, has no schedule or does not exist.
func (s *Service) NextFire(name string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.buses[DefaultBus]; ok {
		if r, ok := b.rules[name]; ok {
			return r.next
		}
	}
	return time.Time{}
}
