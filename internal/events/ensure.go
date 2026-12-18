package events

// EnsureBus creates a bus, or gives the bus of that name, as after a
// restore, the description. The default bus always exists.
func (s *Service) EnsureBus(name, description string) error {
	if name == DefaultBus {
		return nil
	}
	s.mu.Lock()
	if b, ok := s.buses[name]; ok {
		b.description = description
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	_, err := s.CreateEventBus(name, description, nil)
	return err
}

// BusExists reports whether a bus of this name exists.
func (s *Service) BusExists(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.buses[name]
	return ok
}

// ValidateTargets checks targets as PutTargets does, without a rule.
func ValidateTargets(targets []Target) error {
	if len(targets) > maxTargetsPerRule {
		return errLimitExceeded("A rule has at most 5 targets.")
	}
	seen := map[string]bool{}
	for _, t := range targets {
		if err := t.validate(); err != nil {
			return err
		}
		if seen[t.ID] {
			return errValidation("The same target id is given twice: " + t.ID + ".")
		}
		seen[t.ID] = true
	}
	return nil
}
