package sfn

// SetRoutingRandom makes alias routing draw its numbers in [0, n) from fn,
// so that a test knows which version an alias picks.
func (s *Service) SetRoutingRandom(fn func(n int) int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pick = fn
}
