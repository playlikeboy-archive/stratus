package kinesis

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/eventstream"
)

const (
	// subscriptionLifetime is how long a SubscribeToShard stream lasts.
	subscriptionLifetime = 5 * time.Minute
	// subscriptionHeartbeat is how often an idle subscription sends an event
	// without records, so the consumer sees it is alive and how far behind.
	subscriptionHeartbeat = 5 * time.Second
	// resubscribeAfter is how long after a successful SubscribeToShard of a
	// consumer and shard another one of the same is refused.
	resubscribeAfter = 5 * time.Second
	// eventBytes is about the most record data one event carries.
	eventBytes = 2 << 20

	eventJSON = "application/json"

	// http1Settle is how long a subscription over HTTP/1.x waits before it
	// answers. The AWS SDK for Go v2 (smithy-go 1.30) closes a request's
	// body as soon as the response headers arrive, while its transport may
	// still be checking that body for excess bytes; that check then fails
	// and the transport closes the connection, and the event stream with it.
	// Kinesis is a network away, so the check is always done first; on a
	// loopback answer the race is real. HTTP/2 reads the body differently and
	// does not wait.
	http1Settle = 50 * time.Millisecond
)

type startingPosition struct {
	Type           string
	SequenceNumber string
	Timestamp      *float64
}

type subscribeInput struct {
	ConsumerARN      string
	ShardId          string
	StartingPosition *startingPosition
	DryRun           bool
}

// spec validates the starting position as GetShardIterator validates its
// iterator type.
func (p *startingPosition) spec() (iteratorSpec, error) {
	if p == nil {
		return iteratorSpec{}, errConstraint("startingPosition", "Member must not be null")
	}
	spec := iteratorSpec{kind: p.Type}
	switch p.Type {
	case "TRIM_HORIZON", "LATEST":
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		if p.SequenceNumber == "" {
			return spec, errInvalidArgument("SequenceNumber is required for StartingPosition type " + p.Type + ".")
		}
		seq, err := parseSeq(p.SequenceNumber)
		if err != nil {
			return spec, err
		}
		spec.seq = seq
	case "AT_TIMESTAMP":
		if p.Timestamp == nil {
			return spec, errInvalidArgument("Timestamp is required for StartingPosition type AT_TIMESTAMP.")
		}
		spec.timestamp = fromEpoch(*p.Timestamp)
	case "":
		return spec, errConstraint("startingPosition.type", "Member must not be null")
	default:
		return spec, errConstraint("startingPosition.type",
			"Member must satisfy enum value set: [AT_SEQUENCE_NUMBER, AFTER_SEQUENCE_NUMBER, TRIM_HORIZON, LATEST, AT_TIMESTAMP]")
	}
	return spec, nil
}

// subscriptionEvent is the payload of a SubscribeToShardEvent.
type subscriptionEvent struct {
	Records                    []recordView
	ContinuationSequenceNumber string       `json:",omitempty"`
	MillisBehindLatest         int64        `json:"MillisBehindLatest"`
	ChildShards                []childShard `json:",omitempty"`
}

// subscribeToShard answers SubscribeToShard: an event stream that pushes the
// shard's records to the consumer as they arrive, for up to five minutes. A
// request Kinesis refuses before it streams is answered with a plain JSON
// error; a failure while streaming ends the stream with an exception event.
func (s *Service) subscribeToShard(w http.ResponseWriter, r *http.Request, in subscribeInput) error {
	if in.ConsumerARN == "" {
		return errConstraint("consumerARN", "Member must not be null")
	}
	if !shardIDPattern.MatchString(in.ShardId) {
		return errConstraint("shardId", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	spec, err := in.StartingPosition.spec()
	if err != nil {
		return err
	}
	name, err := s.streamOfConsumerARN(in.ConsumerARN)
	if err != nil {
		return err
	}
	st, err := s.lookup(name, "")
	if err != nil {
		return s.consumerNotFound(in.ConsumerARN)
	}
	sub, idx, next, err := s.subscribe(st, in.ConsumerARN, in.ShardId, spec, in.DryRun)
	if err != nil {
		return err
	}

	if r.ProtoMajor < 2 {
		select {
		case <-time.After(http1Settle):
		case <-r.Context().Done():
			return nil
		}
	}
	w.Header().Set("Content-Type", eventstream.ContentType)
	w.WriteHeader(http.StatusOK)
	out := &eventWriter{w: w, rc: http.NewResponseController(w)}
	if !out.send(eventstream.Event("initial-response", eventJSON, []byte("{}"))) {
		return nil
	}
	s.stream(r, out, st, in.ConsumerARN, sub, idx, next)
	return nil
}

// subscribe checks the consumer and shard and registers the subscription,
// ending an older one of the same consumer and shard. It returns the shard's
// index and the first sequence number to send. A dry run makes the same
// checks and then answers DryRunOperationException, leaving the consumer's
// subscriptions as they were.
func (s *Service) subscribe(st *stream, consumerARN, shardID string, spec iteratorSpec, dryRun bool) (*subscription, int, uint64, error) {
	now := s.clock.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.deleted {
		return nil, 0, 0, s.consumerNotFound(consumerARN)
	}
	c := st.findConsumer(consumerARN)
	if c == nil {
		return nil, 0, 0, s.consumerNotFound(consumerARN)
	}
	sh := st.findShard(shardID)
	if sh == nil {
		return nil, 0, 0, s.shardNotFound(st, shardID)
	}
	if (spec.kind == "AT_SEQUENCE_NUMBER" || spec.kind == "AFTER_SEQUENCE_NUMBER") &&
		(spec.seq < st.firstSeq || spec.seq > st.lastSeq) {
		return nil, 0, 0, errInvalidArgument("StartingSequenceNumber " + formatSeq(spec.seq) + " used in SubscribeToShard on shard " +
			sh.id + " in stream " + st.name + " under account " + s.identity.Account + " is invalid.")
	}
	if prev := c.subs[shardID]; prev != nil {
		if now.Sub(prev.started) < resubscribeAfter {
			return nil, 0, 0, errInUse("Another active subscription exists for consumer " + consumerARN + " on shard " + shardID +
				". Wait 5 seconds after a successful SubscribeToShard before calling it again.")
		}
		if !dryRun {
			prev.end()
		}
	}
	if dryRun {
		return nil, 0, 0, errDryRun()
	}
	sub := &subscription{started: now, ended: make(chan struct{})}
	c.subs[shardID] = sub
	return sub, sh.index(), spec.position(st, sh), nil
}

func (sub *subscription) end() {
	select {
	case <-sub.ended:
	default:
		close(sub.ended)
	}
}

// stream sends events until the lifetime is over, the shard ends, the
// client goes or the subscription is ended.
func (s *Service) stream(r *http.Request, out *eventWriter, st *stream, consumerARN string, sub *subscription, idx int, next uint64) {
	lifetime := time.NewTimer(time.Duration(s.subLifetime.Load()))
	defer lifetime.Stop()
	every := time.Duration(s.subHeartbeat.Load())
	heartbeat := time.NewTicker(every)
	defer heartbeat.Stop()
	due := true // the first event goes at once, records or not
	for {
		changed := st.waitChannel()
		ev, ended, exception := s.nextEvent(st, consumerARN, idx, &next)
		if exception != nil {
			body, _ := json.Marshal(map[string]string{"message": exception.Message})
			out.send(eventstream.Exception(exception.Code, eventJSON, body))
			return
		}
		if len(ev.Records) > 0 || ended || due {
			payload, err := json.Marshal(ev)
			if err != nil || !out.send(eventstream.Event("SubscribeToShardEvent", eventJSON, payload)) {
				return
			}
			due = false
			heartbeat.Reset(every)
		}
		if ended {
			return
		}
		if len(ev.Records) > 0 {
			continue // more may be waiting
		}
		select {
		case <-changed:
		case <-heartbeat.C:
			due = true
		case <-lifetime.C:
			return
		case <-sub.ended:
			return
		case <-r.Context().Done():
			return
		}
	}
}

// nextEvent reads what follows *next in the shard and moves *next past it.
func (s *Service) nextEvent(st *stream, consumerARN string, idx int, next *uint64) (subscriptionEvent, bool, *awsapi.Error) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted {
		return subscriptionEvent{}, false, errStreamNotFound(st.name, s.identity.Account)
	}
	if st.findConsumer(consumerARN) == nil {
		return subscriptionEvent{}, false, s.consumerNotFound(consumerARN)
	}
	sh := st.shards[idx]
	if !sh.visible() {
		return subscriptionEvent{}, false, s.shardNotFound(st, sh.id)
	}
	read := readShard(st, sh, *next, defaultLimit, eventBytes)
	*next = read.next
	ev := subscriptionEvent{Records: recordViews(read.records), MillisBehindLatest: read.millisBehind}
	if read.ended {
		ev.ChildShards = st.children(sh)
		return ev, true, nil
	}
	cont := sh.startSeq
	if read.next > 0 && read.next-1 > cont {
		cont = read.next - 1
	}
	ev.ContinuationSequenceNumber = formatSeq(cont)
	return ev, false, nil
}

// eventWriter writes event stream messages and flushes each at once.
type eventWriter struct {
	mu sync.Mutex
	w  http.ResponseWriter
	rc *http.ResponseController
}

// send reports whether the message reached the connection.
func (e *eventWriter) send(m eventstream.Message) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := eventstream.Write(e.w, m); err != nil {
		return false
	}
	return e.rc.Flush() == nil
}
