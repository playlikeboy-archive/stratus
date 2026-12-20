package kinesis

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	// iteratorTTL is how long a shard iterator stays valid after it is issued.
	iteratorTTL = 5 * time.Minute

	defaultLimit     = 10000
	maxResponseBytes = 10 << 20
)

// iterator is the decoded state behind a shard iterator token: a position in
// one shard of one incarnation of a stream, and when it was issued.
type iterator struct {
	gen    uint64
	stream string
	shard  int
	next   uint64 // the first sequence number it will return
	issued time.Time
}

// encode renders the iterator as an opaque token. The stream name cannot
// contain "|", so the fields split unambiguously.
func (it iterator) encode() string {
	raw := fmt.Sprintf("v1|%d|%s|%d|%d|%d", it.gen, it.stream, it.shard, it.next, it.issued.UnixMilli())
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeIterator(token string) (iterator, error) {
	invalid := errInvalidArgument("Invalid ShardIterator.")
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return iterator{}, invalid
	}
	f := strings.Split(string(raw), "|")
	if len(f) != 6 || f[0] != "v1" {
		return iterator{}, invalid
	}
	gen, err1 := strconv.ParseUint(f[1], 10, 64)
	idx, err2 := strconv.Atoi(f[3])
	next, err3 := strconv.ParseUint(f[4], 10, 64)
	ms, err4 := strconv.ParseInt(f[5], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || idx < 0 {
		return iterator{}, invalid
	}
	return iterator{gen: gen, stream: f[2], shard: idx, next: next, issued: time.UnixMilli(ms)}, nil
}

// iteratorSpec is a GetShardIterator request after validation.
type iteratorSpec struct {
	kind      string
	seq       uint64
	timestamp time.Time
}

// shardIterator issues an iterator over shard id of st.
// With limited, the call counts against the shard's limit of
// GetShardIterator calls.
func (s *Service) shardIterator(st *stream, id string, spec iteratorSpec, limited bool) (string, error) {
	idx, ok := parseShardID(id)
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted {
		return "", s.gone(st)
	}
	if !ok || idx >= len(st.shards) || !st.shards[idx].visible() {
		return "", s.shardNotFound(st, id)
	}
	sh := st.shards[idx]
	if (spec.kind == "AT_SEQUENCE_NUMBER" || spec.kind == "AFTER_SEQUENCE_NUMBER") &&
		(spec.seq < st.firstSeq || spec.seq > st.lastSeq) {
		return "", errInvalidArgument("StartingSequenceNumber " + formatSeq(spec.seq) + " used in GetShardIterator on shard " +
			sh.id + " in stream " + st.name + " under account " + s.identity.Account + " is invalid.")
	}
	now := s.clock.Now()
	if limited && s.throttles(st) && !s.admitIterator(sh, now) {
		return "", s.errThroughputExceeded(st, sh.id)
	}
	next := spec.position(st, sh)
	it := iterator{gen: st.gen, stream: st.name, shard: idx, next: next, issued: now}
	return it.encode(), nil
}

// position is the first sequence number a read from spec in sh returns.
// The caller holds st.mu.
func (spec iteratorSpec) position(st *stream, sh *shard) uint64 {
	switch spec.kind {
	case "LATEST":
		return st.lastSeq + 1
	case "AT_SEQUENCE_NUMBER":
		return spec.seq
	case "AFTER_SEQUENCE_NUMBER":
		if spec.seq < ^uint64(0) {
			return spec.seq + 1
		}
		return spec.seq
	case "AT_TIMESTAMP":
		if i := sh.indexAt(spec.timestamp); i < len(sh.records) {
			return sh.records[i].seq
		}
		return st.lastSeq + 1 // no record at or after the timestamp: the tip
	}
	return 0 // TRIM_HORIZON
}

// recordsResult is what one GetRecords call read.
type recordsResult struct {
	records      []record
	nextIterator string // empty at the end of a closed shard
	millisBehind int64
	children     []childShard // set at the end of a closed shard
}

// getRecords reads from the iterator's position. It returns at once and never
// waits for data. It hands back a next iterator, except when the read reaches
// the end of a closed shard: it then names the shard's children instead.
// With limited, the call counts against the shard's read limits.
func (s *Service) getRecords(token string, limit int, limited bool) (recordsResult, error) {
	it, err := decodeIterator(token)
	if err != nil {
		return recordsResult{}, err
	}
	st, err := s.lookup(it.stream, "")
	if err != nil {
		return recordsResult{}, errNotFound("The shard iterator refers to a stream that does not exist.")
	}
	now := s.clock.Now()

	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted || st.gen != it.gen || it.shard >= len(st.shards) || !st.shards[it.shard].visible() {
		return recordsResult{}, errNotFound("The shard iterator refers to a stream or shard that does not exist.")
	}
	if now.Sub(it.issued) > iteratorTTL {
		return recordsResult{}, errExpiredIterator()
	}
	sh := st.shards[it.shard]
	limited = limited && s.throttles(st)
	if limited && !s.admitRead(sh, now) {
		return recordsResult{}, s.errThroughputExceeded(st, sh.id)
	}
	r := readShard(st, sh, it.next, limit, maxResponseBytes)
	if limited {
		s.chargeRead(sh, r.records)
	}
	out := recordsResult{records: r.records, millisBehind: r.millisBehind}
	if r.ended {
		out.children = st.children(sh)
		return out, nil
	}
	out.nextIterator = iterator{gen: st.gen, stream: st.name, shard: it.shard, next: r.next, issued: now}.encode()
	return out, nil
}

// shardRead is what one read of a shard found.
type shardRead struct {
	records      []record
	next         uint64 // where the next read starts
	millisBehind int64
	ended        bool // the shard is closed and nothing is left after records
}

// readShard reads up to limit records, and about maxBytes, of sh from next
// on. The caller holds st.mu.
func readShard(st *stream, sh *shard, next uint64, limit, maxBytes int) shardRead {
	records, rest := collect(sh, next, limit, maxBytes)
	out := shardRead{records: records, next: next}
	if n := len(records); n > 0 {
		out.next = records[n-1].seq + 1
		tip := sh.records[len(sh.records)-1]
		out.millisBehind = tip.arrival.Sub(records[n-1].arrival).Milliseconds()
	}
	out.ended = sh.closed && rest == 0
	return out
}

// childShard is a shard that took over hash keys of a closed one.
type childShard struct {
	ShardId      string
	ParentShards []string
	HashKeyRange hashKeyRange
}

// children lists the shards that name sh as a parent. The caller holds st.mu.
func (st *stream) children(sh *shard) []childShard {
	out := []childShard{}
	for _, c := range st.shards[sh.index()+1:] {
		if c.parent != sh.id && c.adjacentParent != sh.id {
			continue
		}
		parents := []string{c.parent}
		if c.adjacentParent != "" {
			parents = append(parents, c.adjacentParent)
		}
		out = append(out, childShard{
			ShardId: c.id, ParentShards: parents,
			HashKeyRange: hashKeyRange{StartingHashKey: c.start.String(), EndingHashKey: c.end.String()},
		})
	}
	return out
}

// collect returns up to limit records from the first one at or after next,
// stopping before they would pass maxBytes, but never empty-handed when a
// record is there, and how many records are left after them. The slice
// shares the stored records' payloads, which are immutable, and is detached
// from the shard's own backing array.
func collect(sh *shard, next uint64, limit, maxBytes int) (records []record, rest int) {
	from := sh.indexFrom(next)
	size, end := 0, from
	for end < len(sh.records) && end-from < limit {
		size += len(sh.records[end].data) + len(sh.records[end].pk)
		if size > maxBytes && end > from {
			break
		}
		end++
	}
	return append([]record(nil), sh.records[from:end]...), len(sh.records) - end
}
