package sns

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync"
	"time"
)

const (
	// dedupInterval is how long a FIFO topic remembers a deduplication id.
	dedupInterval = 5 * time.Minute

	maxFifoIDLength = 128

	// firstSequence is where the sequence numbers of a FIFO topic start: 20
	// digits, like SNS's; clients treat them as opaque strings.
	firstSequence uint64 = 10_000_000_000_000_000_000
)

// dedupCache is what a FIFO topic remembers of the messages of the last five
// minutes, by deduplication key.
type dedupCache struct {
	seen  map[string]dedupEntry
	order []dedupRecord // the entries of seen by expiry, oldest first
}

type dedupEntry struct {
	out     PublishOutput
	expires time.Time
}

type dedupRecord struct {
	key     string
	expires time.Time
}

func (d *dedupCache) duplicate(key string, now time.Time) (PublishOutput, bool) {
	d.forget(now)
	e, ok := d.seen[key]
	return e.out, ok
}

func (d *dedupCache) remember(key string, out PublishOutput, now time.Time) {
	if d.seen == nil {
		d.seen = map[string]dedupEntry{}
	}
	expires := now.Add(dedupInterval)
	d.seen[key] = dedupEntry{out: out, expires: expires}
	d.order = append(d.order, dedupRecord{key: key, expires: expires})
}

func (d *dedupCache) forget(now time.Time) {
	n := 0
	for ; n < len(d.order) && !d.order[n].expires.After(now); n++ {
		r := d.order[n]
		if e, ok := d.seen[r.key]; ok && e.expires.Equal(r.expires) {
			delete(d.seen, r.key)
		}
	}
	d.order = d.order[n:]
}

func (t *topic) nextSequence() string {
	n := firstSequence + t.sequence
	t.sequence++
	return strconv.FormatUint(n, 10)
}

// contentDedupID is the deduplication id of a message of a topic with
// content-based deduplication: the SHA-256 of the message.
func contentDedupID(message string) string {
	sum := sha256.Sum256([]byte(message))
	return hex.EncodeToString(sum[:])
}

// deliveryOrder makes the deliveries of a FIFO topic's messages happen in
// sequence order without holding the service's lock while they run: each
// publish takes a ticket under the lock, then waits for its turn.
type deliveryOrder struct {
	mu     sync.Mutex
	cond   *sync.Cond
	issued uint64 // guarded by the service's lock
	next   uint64 // guarded by mu
}

func newDeliveryOrder() *deliveryOrder {
	o := &deliveryOrder{}
	o.cond = sync.NewCond(&o.mu)
	return o
}

// ticketLocked hands out the next turn; the caller holds the service's lock.
func (o *deliveryOrder) ticketLocked() uint64 {
	t := o.issued
	o.issued++
	return t
}

// run waits for the ticket's turn, runs fn and hands the turn on.
func (o *deliveryOrder) run(ticket uint64, fn func()) {
	o.mu.Lock()
	for o.next != ticket {
		o.cond.Wait()
	}
	o.mu.Unlock()
	defer func() {
		o.mu.Lock()
		o.next++
		o.cond.Broadcast()
		o.mu.Unlock()
	}()
	fn()
}
