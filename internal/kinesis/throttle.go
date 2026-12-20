package kinesis

import (
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The limits of one shard of a stream in the PROVISIONED mode, a second.
const (
	shardWriteBytes    = 1 << 20 // 1 MiB of records written, partition keys included
	shardWriteRecords  = 1000    // records written
	shardReadBytes     = 2 << 20 // 2 MiB of records read with GetRecords
	shardReadCalls     = 5       // GetRecords calls
	shardIteratorCalls = 5       // GetShardIterator calls
)

// EnforceCapacity makes the service refuse what exceeds the limits of a
// shard, as Kinesis does for a stream in the PROVISIONED mode: PutRecord
// and PutRecords beyond 1,000 records or 1 MiB a second, GetRecords beyond
// 5 calls or 2 MiB a second, GetShardIterator beyond 5 calls a second. A
// stream in the ON_DEMAND mode is never throttled: Kinesis scales it, which
// the emulator does not model. It must be called before the service serves
// requests.
//
// Only the API's calls count and are refused: the records another service
// of the emulator writes or reads, as a Lambda event source mapping does,
// are not.
func (s *Service) EnforceCapacity() { s.capacity = true }

// meter is what is left of one limit of a shard. It fills at the limit a
// second, by the service's clock, and holds one second's worth at most:
// Kinesis keeps no unused capacity for later.
type meter struct {
	left float64
	at   time.Time
	used bool // false until the first use: the meter is full
}

// level brings m up to now and returns what is left of limit.
func (m *meter) level(limit float64, now time.Time) float64 {
	if !m.used {
		m.left, m.used = limit, true
	} else if elapsed := now.Sub(m.at).Seconds(); elapsed > 0 {
		m.left = min(limit, m.left+elapsed*limit)
	}
	m.at = now
	return m.left
}

// shardLimits meters one shard. Service.limitsMu guards it.
type shardLimits struct {
	writeBytes, writeRecords, readBytes, readCalls, iteratorCalls meter
}

// throttles reports whether the limits of st's shards apply.
func (s *Service) throttles(st *stream) bool { return s.capacity && st.mode == modeProvisioned }

// admitWrite takes a record of size bytes from the write limits of sh, or
// reports that they are used up.
func (s *Service) admitWrite(sh *shard, size int, now time.Time) bool {
	s.limitsMu.Lock()
	defer s.limitsMu.Unlock()
	l := &sh.limits
	if l.writeRecords.level(shardWriteRecords, now) < 1 || l.writeBytes.level(shardWriteBytes, now) < float64(size) {
		return false
	}
	l.writeRecords.left--
	l.writeBytes.left -= float64(size)
	return true
}

// admitRead takes one GetRecords call from the read limits of sh, or
// reports that they are used up: five calls were made this second, or the
// calls before returned more than the shard's 2 MiB a second.
func (s *Service) admitRead(sh *shard, now time.Time) bool {
	s.limitsMu.Lock()
	defer s.limitsMu.Unlock()
	l := &sh.limits
	if l.readCalls.level(shardReadCalls, now) < 1 || l.readBytes.level(shardReadBytes, now) <= 0 {
		return false
	}
	l.readCalls.left--
	return true
}

// chargeRead takes the bytes a GetRecords call returned from the read
// limit of sh. A call may return more than is left: the calls after it are
// refused until the limit is back in credit.
func (s *Service) chargeRead(sh *shard, records []record) {
	size := 0
	for _, r := range records {
		size += len(r.data) + len(r.pk)
	}
	s.limitsMu.Lock()
	defer s.limitsMu.Unlock()
	sh.limits.readBytes.left -= float64(size)
}

// admitIterator takes one GetShardIterator call from the limit of sh, or
// reports that it is used up.
func (s *Service) admitIterator(sh *shard, now time.Time) bool {
	s.limitsMu.Lock()
	defer s.limitsMu.Unlock()
	if sh.limits.iteratorCalls.level(shardIteratorCalls, now) < 1 {
		return false
	}
	sh.limits.iteratorCalls.left--
	return true
}

const throughputExceeded = "ProvisionedThroughputExceededException"

// rateExceeded is the message of a throttled record or call.
func (s *Service) rateExceeded(st *stream, shardID string) string {
	return "Rate exceeded for shard " + shardID + " in stream " + st.name + " under account " + s.identity.Account + "."
}

// errThroughputExceeded is Kinesis's answer to a call beyond the limits of
// a shard.
func (s *Service) errThroughputExceeded(st *stream, shardID string) *awsapi.Error {
	return apiError(throughputExceeded, s.rateExceeded(st, shardID))
}
