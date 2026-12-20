// Package kinesis emulates Kinesis Data Streams: streams of shards, each an
// append-only log in memory, written with PutRecord(s) and read through shard
// iterators. A stream is ACTIVE the moment it is created.
package kinesis

import (
	"maps"
	"math/big"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
)

const (
	defaultRetentionHours = 24
	maxRetentionHours     = 8760
	maxShardsPerStream    = 10000
	// maxTotalShards bounds the memory a runaway client can reserve.
	maxTotalShards = 100000
	maxTags        = 50

	modeProvisioned = "PROVISIONED"
	modeOnDemand    = "ON_DEMAND"
	// onDemandShards is how many shards an ON_DEMAND stream starts with.
	onDemandShards = 4
)

var streamNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)

// Service is the Kinesis emulator. It is safe for concurrent use: the stream
// table has one lock and every stream its own, so traffic on one stream never
// waits for another.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector
	// capacity is set when the limits of a shard are enforced; limitsMu
	// guards every shard's limits.
	capacity bool
	limitsMu sync.Mutex

	mu      sync.RWMutex
	streams map[string]*stream
	nextGen uint64

	// subLifetime and subHeartbeat time SubscribeToShard streams, in
	// nanoseconds; atomic, so a test can shorten them while serving.
	subLifetime, subHeartbeat atomic.Int64
}

// stream is one data stream. mu guards everything below it.
type stream struct {
	mu sync.RWMutex

	name    string
	arn     string
	gen     uint64 // tells a re-created stream from its predecessor
	created time.Time
	mode    string

	retentionHours int
	encryptionType string
	keyID          string
	tags           map[string]string
	// shards holds every shard, open and closed, at the index of its id:
	// shardId-000000000003 is shards[3]. A reshard only appends.
	shards []*shard
	// open is the open shards by starting hash key, the ones records go to.
	open []*shard
	// consumers are the registered enhanced fan-out consumers, oldest first.
	consumers []*consumer
	// metrics are the enabled enhanced monitoring metrics, sorted.
	metrics []string
	// policy is the resource policy, a JSON document; empty for none.
	policy string
	// changed is closed, and replaced, whenever records arrive, the shards
	// change or the stream goes: a subscription waits on it for news.
	changed chan struct{}
	// firstSeq is the counter at creation, the time the stream was created in
	// nanoseconds: every stream of a name, in this emulator or one before a
	// restart, issues sequence numbers above those of the ones before it, so a
	// checkpoint of an earlier one is told apart and refused.
	firstSeq uint64
	lastSeq  uint64 // the stream-wide sequence counter, the last number issued
	deleted  bool   // set when the stream leaves the table; see Service.live
}

// New returns an empty service of the given account and region.
func New(identity awsapi.Identity, c clock.Clock) *Service {
	s := &Service{identity: identity, clock: c, streams: map[string]*stream{}}
	s.subLifetime.Store(int64(subscriptionLifetime))
	s.subHeartbeat.Store(int64(subscriptionHeartbeat))
	return s
}

func (s *Service) Name() string         { return "kinesis" }
func (s *Service) TargetPrefix() string { return "Kinesis_20131202." }

// Reset drops all streams. Iterators and in-flight requests of the dropped
// streams then see ResourceNotFoundException.
func (s *Service) Reset() {
	s.mu.Lock()
	dropped := s.streams
	s.streams = map[string]*stream{}
	s.mu.Unlock()
	for _, st := range dropped {
		st.markDeleted()
	}
}

// markDeleted flags a stream that left the table and wakes whoever waits on it.
func (st *stream) markDeleted() {
	st.mu.Lock()
	st.deleted = true
	st.notify()
	st.mu.Unlock()
}

// notify wakes everyone waiting on st.changed. The caller holds st.mu for
// writing.
func (st *stream) notify() {
	if st.changed != nil {
		close(st.changed)
	}
	st.changed = make(chan struct{})
}

// waitChannel is closed at the next change of st.
func (st *stream) waitChannel() <-chan struct{} {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.changed == nil {
		st.changed = make(chan struct{})
	}
	return st.changed
}

// openCount is the number of shards records can go to.
func (st *stream) openCount() int { return len(st.open) }

// CreateStream creates an ACTIVE stream of the given number of shards (1 to
// 10000) that splits the hash key space evenly. It fails with
// ResourceInUseException when the name is taken.
func (s *Service) CreateStream(name string, shards int) error {
	return s.createStream(name, shards, modeProvisioned, nil)
}

func (s *Service) createStream(name string, shards int, mode string, tags map[string]string) error {
	if !streamNamePattern.MatchString(name) {
		return errConstraint("streamName", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	if shards < 1 || shards > maxShardsPerStream {
		return errConstraint("shardCount", "Member must have value between 1 and 10000")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.streams[name]; exists {
		return errInUse("Stream " + name + " under account " + s.identity.Account + " already exists.")
	}
	total := shards
	for _, st := range s.streams {
		st.mu.RLock()
		total += st.openCount()
		st.mu.RUnlock()
	}
	if total > maxTotalShards {
		return errLimitExceeded("The emulator holds at most 100000 shards in total.")
	}
	s.nextGen++
	now := s.clock.Now()
	first := uint64(max(now.UnixNano(), 0))
	created := now.Truncate(time.Millisecond)
	st := &stream{
		name:           name,
		arn:            s.identity.ARN("kinesis", "stream/"+name),
		gen:            s.nextGen,
		created:        created,
		mode:           mode,
		retentionHours: defaultRetentionHours,
		shards:         newShards(shards, first, created),
		firstSeq:       first,
		lastSeq:        first,
		changed:        make(chan struct{}),
	}
	if len(tags) > 0 {
		st.tags = maps.Clone(tags)
	}
	st.reindex()
	s.streams[name] = st
	return nil
}

// DeleteStream removes a stream, its records and its consumers.
func (s *Service) DeleteStream(name string) error {
	s.mu.Lock()
	st, ok := s.streams[name]
	delete(s.streams, name)
	s.mu.Unlock()
	if !ok {
		return errStreamNotFound(name, s.identity.Account)
	}
	st.markDeleted()
	return nil
}

// TrimExpired drops every record older than its stream's retention period, by
// the injected clock, and returns how many it dropped. A closed shard that
// closed longer than the retention period ago goes too, as in Kinesis: it is
// no longer listed and cannot be read. Nothing calls it by itself: retention
// is enforced only when the host asks.
func (s *Service) TrimExpired() int {
	now := s.clock.Now()
	trimmed := 0
	for _, st := range s.snapshot() {
		cutoff := now.Add(-time.Duration(st.retention()) * time.Hour)
		st.mu.Lock()
		for _, sh := range st.shards {
			trimmed += sh.trimBefore(cutoff)
			if sh.closed && !sh.expired && len(sh.records) == 0 && sh.closedAt.Before(cutoff) {
				sh.expired = true
			}
		}
		st.mu.Unlock()
	}
	return trimmed
}

// snapshot lists the streams without holding the table lock afterwards.
func (s *Service) snapshot() []*stream {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*stream, 0, len(s.streams))
	for _, st := range s.streams {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (st *stream) retention() int {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return st.retentionHours
}

// lookup finds a stream by name or, when name is empty, by ARN. The result may
// be deleted a moment later; callers check st.deleted after taking its lock.
func (s *Service) lookup(name, arn string) (*stream, error) {
	if name == "" && arn == "" {
		return nil, errValidation("Either StreamName or StreamARN must be provided.")
	}
	if name == "" {
		parsed, err := s.nameFromARN(arn)
		if err != nil {
			return nil, err
		}
		name = parsed
	}
	s.mu.RLock()
	st, ok := s.streams[name]
	s.mu.RUnlock()
	if !ok {
		return nil, errStreamNotFound(name, s.identity.Account)
	}
	return st, nil
}

// nameFromARN extracts the stream name from a stream ARN of this emulator's
// account and region.
func (s *Service) nameFromARN(arn string) (string, error) {
	prefix := s.identity.ARN("kinesis", "stream/")
	if rest, ok := strings.CutPrefix(arn, prefix); ok && !strings.Contains(rest, "/") && rest != "" {
		return rest, nil
	}
	if parts := strings.SplitN(arn, ":", 6); len(parts) == 6 && parts[0] == "arn" && parts[2] == "kinesis" &&
		strings.HasPrefix(parts[5], "stream/") {
		return "", errNotFound("Stream " + arn + " under account " + s.identity.Account + " not found.")
	}
	return "", errInvalidArgument("Invalid StreamARN: " + arn)
}

// gone is the error of a stream that was deleted after it was looked up.
func (s *Service) gone(st *stream) error { return errStreamNotFound(st.name, s.identity.Account) }

// entry is a record on its way into a stream.
type entry struct {
	data []byte
	pk   string
	hash *big.Int // nil: the hash of the partition key
}

// placement is where an entry landed.
type placement struct {
	shard string
	seq   uint64
	// throttled is a record its shard had no capacity left for: it was
	// not stored.
	throttled bool
}

// put appends the entries to st, in order, under one write lock. With
// limited, a record beyond the limits of its shard is not stored but
// marked throttled; the others are.
func (s *Service) put(st *stream, entries []entry, limited bool) ([]placement, error) {
	now := s.clock.Now().Truncate(time.Millisecond)
	out := make([]placement, len(entries))
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	for i, e := range entries {
		h := e.hash
		if h == nil {
			h = partitionHash(e.pk)
		}
		sh := st.route(h)
		if sh == nil {
			return nil, errInternal("No open shard holds the hash key " + h.String() + ".")
		}
		if limited && s.throttles(st) && !s.admitWrite(sh, len(e.data)+len(e.pk), now) {
			out[i] = placement{shard: sh.id, throttled: true}
			continue
		}
		st.lastSeq++
		sh.append(record{seq: st.lastSeq, arrival: now, data: e.data, pk: e.pk})
		out[i] = placement{shard: sh.id, seq: st.lastSeq}
	}
	st.notify()
	return out, nil
}

// route is the open shard whose hash range holds h: the last one that starts
// at or below it. The open shards always cover the whole hash space.
func (st *stream) route(h *big.Int) *shard {
	i := sort.Search(len(st.open), func(i int) bool { return st.open[i].start.Cmp(h) > 0 })
	if i == 0 || st.open[i-1].end.Cmp(h) < 0 {
		return nil
	}
	return st.open[i-1]
}

// reindex rebuilds st.open after the shards changed. The caller holds st.mu
// for writing, or owns st alone.
func (st *stream) reindex() {
	open := make([]*shard, 0, len(st.shards))
	for _, sh := range st.shards {
		if !sh.closed {
			open = append(open, sh)
		}
	}
	st.open = open
	sort.Slice(st.open, func(i, j int) bool { return st.open[i].start.Cmp(st.open[j].start) < 0 })
}
