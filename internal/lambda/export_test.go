package lambda

import "time"

// SetBatchPayload lowers the payload limit of an event source mapping's
// batch, for tests.
func SetBatchPayload(s *Service, limit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batchPayload = limit
}

// SetFastRetries shortens the waits between retries and polls, for tests.
func SetFastRetries(s *Service) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retryDelays = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}
	s.streamRetryDelay = 10 * time.Millisecond
	s.maxStreamRetryDelay = 50 * time.Millisecond
	s.idlePoll = 20 * time.Millisecond
}
