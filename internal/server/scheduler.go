package server

import (
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/events"
	"github.com/stratus-emulator/stratus/internal/scheduler"
)

// addScheduler adds EventBridge Scheduler, which invokes its targets through
// bus's target registry.
func (s *Server) addScheduler(bus *events.Service, c clock.Clock) {
	s.schedules = scheduler.New(s.identity, c, bus)
	s.gateway.Add(s.schedules)
}
