package kinesis

import "time"

// SetSubscriptionTimings shortens SubscribeToShard's lifetime and heartbeat
// for a test.
func SetSubscriptionTimings(s *Service, lifetime, heartbeat time.Duration) {
	s.subLifetime.Store(int64(lifetime))
	s.subHeartbeat.Store(int64(heartbeat))
}
