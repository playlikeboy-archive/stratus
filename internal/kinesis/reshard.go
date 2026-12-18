package kinesis

import (
	"math/big"
	"regexp"
	"strconv"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// maxShardsEver bounds the shards, closed ones included, one stream keeps:
// every split and merge adds shards and only retention takes them away.
const maxShardsEver = 100000

var (
	shardIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)
	hashKeyPattern = regexp.MustCompile(`^(0|[1-9]\d{0,38})$`)
)

// findShard is the listed shard of the id, or nil. The caller holds st.mu.
func (st *stream) findShard(id string) *shard {
	idx, ok := parseShardID(id)
	if !ok || idx >= len(st.shards) || !st.shards[idx].visible() {
		return nil
	}
	return st.shards[idx]
}

// closeShard closes sh at the current counter. The caller holds st.mu for
// writing.
func (st *stream) closeShard(sh *shard, now time.Time) {
	sh.closed = true
	sh.endSeq = st.lastSeq
	sh.closedAt = now
}

// addShard appends an open shard. The caller holds st.mu for writing.
func (st *stream) addShard(start, end *big.Int, parent, adjacentParent string, now time.Time) *shard {
	sh := &shard{
		id: shardID(len(st.shards)), start: start, end: end,
		parent: parent, adjacentParent: adjacentParent,
		startSeq: st.lastSeq, created: now,
	}
	st.shards = append(st.shards, sh)
	return sh
}

// split closes sh and opens two children: one below key, one from key on.
// The children's sequence numbers start above every number of the parent.
// The caller holds st.mu for writing and calls reindex afterwards.
func (st *stream) split(sh *shard, key *big.Int, now time.Time) (low, high *shard) {
	st.closeShard(sh, now)
	st.lastSeq++
	low = st.addShard(sh.start, new(big.Int).Sub(key, big.NewInt(1)), sh.id, "", now)
	high = st.addShard(key, sh.end, sh.id, "", now)
	return low, high
}

// merge closes a and its adjacent b and opens their union, whose parent is a
// and adjacent parent b. The caller holds st.mu for writing and calls reindex
// afterwards.
func (st *stream) merge(a, b *shard, now time.Time) *shard {
	st.closeShard(a, now)
	st.closeShard(b, now)
	st.lastSeq++
	lo, hi := a, b
	if b.start.Cmp(a.start) < 0 {
		lo, hi = b, a
	}
	return st.addShard(lo.start, hi.end, a.id, b.id, now)
}

// adjacent is whether the hash ranges of a and b touch.
func adjacent(a, b *shard) bool {
	one := big.NewInt(1)
	return new(big.Int).Add(a.end, one).Cmp(b.start) == 0 || new(big.Int).Add(b.end, one).Cmp(a.start) == 0
}

// scaleUniform reshapes the open shards into target shards of equal hash
// ranges, as UNIFORM_SCALING does: it splits the open shards at every new
// boundary that falls inside one, then merges what lies between two
// boundaries, pairwise, so every new shard has at most two parents. Shards
// made and closed on the way stay in the lineage, as in Kinesis. The caller
// holds st.mu for writing.
func (st *stream) scaleUniform(target int, now time.Time) {
	starts := uniformStarts(target)
	var pieces []*shard
	j := 1
	for _, sh := range st.open {
		cur := sh
		for j < target && starts[j].Cmp(cur.end) <= 0 {
			if starts[j].Cmp(cur.start) > 0 {
				low, high := st.split(cur, starts[j], now)
				pieces = append(pieces, low)
				cur = high
			}
			j++
		}
		pieces = append(pieces, cur)
	}
	k := 0
	for i := range target {
		limit := starts[i+1]
		var group *shard
		for k < len(pieces) && pieces[k].start.Cmp(limit) < 0 {
			if group == nil {
				group = pieces[k]
			} else {
				group = st.merge(group, pieces[k], now)
			}
			k++
		}
	}
	st.reindex()
}

type splitShardInput struct {
	streamRef
	ShardToSplit       string
	NewStartingHashKey string
}

func (s *Service) splitShard(in splitShardInput) (any, error) {
	if !shardIDPattern.MatchString(in.ShardToSplit) {
		return nil, errConstraint("shardToSplit", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	if !hashKeyPattern.MatchString(in.NewStartingHashKey) {
		return nil, errConstraint("newStartingHashKey", "Member must satisfy regular expression pattern: 0|([1-9]\\d{0,38})")
	}
	key, _ := new(big.Int).SetString(in.NewStartingHashKey, 10)
	st, err := s.resolve(in.streamRef)
	if err != nil {
		return nil, err
	}
	total := s.openShardTotal()
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := s.reshardable(st); err != nil {
		return nil, err
	}
	sh := st.findShard(in.ShardToSplit)
	if sh == nil {
		return nil, s.shardNotFound(st, in.ShardToSplit)
	}
	if sh.closed {
		return nil, s.alreadyResharded(st, sh.id)
	}
	if lowest := new(big.Int).Add(sh.start, big.NewInt(1)); key.Cmp(lowest) <= 0 || key.Cmp(sh.end) >= 0 {
		return nil, errInvalidArgument("NewStartingHashKey " + in.NewStartingHashKey + " used in SplitShard() on shard " + sh.id +
			" in stream " + st.name + " under account " + s.identity.Account +
			" is not both greater than one plus the shard's StartingHashKey " + lowest.String() +
			" and less than the shard's EndingHashKey " + sh.end.String() + ".")
	}
	if err := s.checkShardLimits(st, st.openCount()+1, total+1, 2); err != nil {
		return nil, err
	}
	st.split(sh, key, s.clock.Now().Truncate(time.Millisecond))
	st.reindex()
	st.notify()
	return empty{}, nil
}

type mergeShardsInput struct {
	streamRef
	ShardToMerge         string
	AdjacentShardToMerge string
}

func (s *Service) mergeShards(in mergeShardsInput) (any, error) {
	if !shardIDPattern.MatchString(in.ShardToMerge) {
		return nil, errConstraint("shardToMerge", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	if !shardIDPattern.MatchString(in.AdjacentShardToMerge) {
		return nil, errConstraint("adjacentShardToMerge", "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+ and have length between 1 and 128")
	}
	st, err := s.resolve(in.streamRef)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := s.reshardable(st); err != nil {
		return nil, err
	}
	a, b := st.findShard(in.ShardToMerge), st.findShard(in.AdjacentShardToMerge)
	switch {
	case a == nil:
		return nil, s.shardNotFound(st, in.ShardToMerge)
	case b == nil:
		return nil, s.shardNotFound(st, in.AdjacentShardToMerge)
	case a.closed:
		return nil, s.alreadyResharded(st, a.id)
	case b.closed:
		return nil, s.alreadyResharded(st, b.id)
	case a == b || !adjacent(a, b):
		return nil, errInvalidArgument("Shards " + a.id + " and " + b.id + " in stream " + st.name + " under account " +
			s.identity.Account + " are not an adjacent pair of shards eligible for merging")
	}
	if err := s.checkShardLimits(st, st.openCount()-1, 0, 1); err != nil {
		return nil, err
	}
	st.merge(a, b, s.clock.Now().Truncate(time.Millisecond))
	st.reindex()
	st.notify()
	return empty{}, nil
}

type updateShardCountInput struct {
	streamRef
	TargetShardCount *int
	ScalingType      string
}

func (s *Service) updateShardCount(in updateShardCountInput) (any, error) {
	if in.TargetShardCount == nil {
		return nil, errConstraint("targetShardCount", "Member must not be null")
	}
	target := *in.TargetShardCount
	if target < 1 || target > maxShardsPerStream {
		return nil, errConstraint("targetShardCount", "Member must have value between 1 and 10000")
	}
	switch in.ScalingType {
	case "UNIFORM_SCALING":
	case "":
		return nil, errConstraint("scalingType", "Member must not be null")
	default:
		return nil, errConstraint("scalingType", "Member must satisfy enum value set: [UNIFORM_SCALING]")
	}
	st, err := s.resolve(in.streamRef)
	if err != nil {
		return nil, err
	}
	total := s.openShardTotal()
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := s.reshardable(st); err != nil {
		return nil, err
	}
	current := st.openCount()
	switch {
	case target > 2*current:
		return nil, errLimitExceeded("UpdateShardCount cannot scale up over double your current open shard count. Current open shard count: " +
			strconv.Itoa(current) + " Target shard count: " + strconv.Itoa(target))
	case 2*target < current:
		return nil, errLimitExceeded("UpdateShardCount cannot scale down below half your current open shard count. Current open shard count: " +
			strconv.Itoa(current) + " Target shard count: " + strconv.Itoa(target))
	}
	// Splits and merges on the way add at most 2 shards per new boundary
	// and one per merge.
	if err := s.checkShardLimits(st, target, total-current+target, 3*target+current); err != nil {
		return nil, err
	}
	st.scaleUniform(target, s.clock.Now().Truncate(time.Millisecond))
	st.notify()
	return map[string]any{
		"StreamName": st.name, "StreamARN": st.arn,
		"CurrentShardCount": current, "TargetShardCount": target,
	}, nil
}

// reshardable refuses a deleted stream and an ON_DEMAND one, whose shards
// Kinesis manages by itself. The caller holds st.mu.
func (s *Service) reshardable(st *stream) error {
	if st.deleted {
		return s.gone(st)
	}
	if st.mode == modeOnDemand {
		return errValidation("Stream " + st.name + " under account " + s.identity.Account +
			" is in ON_DEMAND mode. Resharding is only supported for streams in PROVISIONED mode.")
	}
	return nil
}

// checkShardLimits refuses a reshard that would pass the open shards of a
// stream (open), of the emulator (total, 0 to skip) or the shards a stream
// keeps (added more).
func (s *Service) checkShardLimits(st *stream, open, total, added int) error {
	switch {
	case open > maxShardsPerStream:
		return errLimitExceeded("A stream can have at most 10000 open shards.")
	case total > maxTotalShards:
		return errLimitExceeded("The emulator holds at most 100000 open shards in total.")
	case len(st.shards)+added > maxShardsEver:
		return errLimitExceeded("The stream keeps too many closed shards; they go once past the retention period.")
	}
	return nil
}

// openShardTotal counts the open shards of every stream.
func (s *Service) openShardTotal() int {
	total := 0
	for _, st := range s.snapshot() {
		st.mu.RLock()
		total += st.openCount()
		st.mu.RUnlock()
	}
	return total
}

func (s *Service) shardNotFound(st *stream, id string) *awsapi.Error {
	return errNotFound("Shard " + id + " in stream " + st.name + " under account " + s.identity.Account + " does not exist.")
}

func (s *Service) alreadyResharded(st *stream, id string) *awsapi.Error {
	return errInUse("Shard " + id + " in stream " + st.name + " under account " + s.identity.Account +
		" has already been merged or split, and thus is not eligible for merging or splitting.")
}
