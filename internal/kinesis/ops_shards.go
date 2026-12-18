package kinesis

import (
	"encoding/base64"
	"strconv"
	"strings"
	"time"
)

const defaultMaxResults = 1000

type hashKeyRange struct {
	StartingHashKey string
	EndingHashKey   string
}

type sequenceNumberRange struct {
	StartingSequenceNumber string
	EndingSequenceNumber   string `json:",omitempty"`
}

type shardView struct {
	ShardId               string
	ParentShardId         string `json:",omitempty"`
	AdjacentParentShardId string `json:",omitempty"`
	HashKeyRange          hashKeyRange
	SequenceNumberRange   sequenceNumberRange
}

func viewOf(sh *shard) shardView {
	v := shardView{
		ShardId:               sh.id,
		ParentShardId:         sh.parent,
		AdjacentParentShardId: sh.adjacentParent,
		HashKeyRange:          hashKeyRange{StartingHashKey: sh.start.String(), EndingHashKey: sh.end.String()},
		SequenceNumberRange:   sequenceNumberRange{StartingSequenceNumber: formatSeq(sh.startSeq)},
	}
	if sh.closed {
		v.SequenceNumberRange.EndingSequenceNumber = formatSeq(sh.endSeq)
	}
	return v
}

// pageShards lists up to limit listed shards after the shard exclusiveStart
// that pass keep (nil keeps every one), and whether more follow. The caller
// holds st.mu.
func pageShards(st *stream, exclusiveStart string, limit int, keep func(*shard) bool) ([]shardView, bool, error) {
	from := 0
	if exclusiveStart != "" {
		idx, ok := parseShardID(exclusiveStart)
		if !ok {
			return nil, false, errInvalidArgument("Invalid ExclusiveStartShardId: " + exclusiveStart)
		}
		from = idx + 1
	}
	if from > len(st.shards) {
		from = len(st.shards)
	}
	page := []shardView{}
	for _, sh := range st.shards[from:] {
		if !sh.visible() || (keep != nil && !keep(sh)) {
			continue
		}
		if len(page) == limit {
			return page, true, nil
		}
		page = append(page, viewOf(sh))
	}
	return page, false, nil
}

type shardFilter struct {
	Type      string
	ShardId   string
	Timestamp *float64
}

// keep turns the filter into a test of a shard, for a stream whose lock the
// caller holds, and the shard id to list after.
func (f *shardFilter) keep(st *stream) (keep func(*shard) bool, after string, err error) {
	if f == nil {
		return nil, "", nil
	}
	atTrimHorizon := func(sh *shard) bool {
		for _, p := range []string{sh.parent, sh.adjacentParent} {
			if p != "" && st.findShard(p) != nil {
				return false
			}
		}
		return true
	}
	var t time.Time
	switch f.Type {
	case "AT_TIMESTAMP", "FROM_TIMESTAMP":
		if f.Timestamp == nil {
			return nil, "", errInvalidArgument("Timestamp must be specified for ShardFilter type " + f.Type + ".")
		}
		t = fromEpoch(*f.Timestamp)
	}
	switch f.Type {
	case "AFTER_SHARD_ID":
		if f.ShardId == "" {
			return nil, "", errInvalidArgument("ShardId must be specified for ShardFilter type AFTER_SHARD_ID.")
		}
		if _, ok := parseShardID(f.ShardId); !ok {
			return nil, "", errInvalidArgument("Invalid ShardId in ShardFilter: " + f.ShardId)
		}
		return nil, f.ShardId, nil
	case "AT_TRIM_HORIZON":
		return atTrimHorizon, "", nil
	case "FROM_TRIM_HORIZON":
		return nil, "", nil
	case "AT_LATEST":
		return func(sh *shard) bool { return !sh.closed }, "", nil
	case "AT_TIMESTAMP":
		// A shard at the trim horizon counts as open since ever: an earlier
		// timestamp than any data left lists the oldest shards.
		return func(sh *shard) bool {
			return (!sh.created.After(t) || atTrimHorizon(sh)) && (!sh.closed || sh.closedAt.After(t))
		}, "", nil
	case "FROM_TIMESTAMP":
		return func(sh *shard) bool { return !sh.closed || sh.closedAt.After(t) }, "", nil
	case "":
		return nil, "", errConstraint("shardFilter.type", "Member must not be null")
	}
	return nil, "", errConstraint("shardFilter.type",
		"Member must satisfy enum value set: [AFTER_SHARD_ID, AT_TRIM_HORIZON, FROM_TRIM_HORIZON, AT_LATEST, AT_TIMESTAMP, FROM_TIMESTAMP]")
}

type listShardsInput struct {
	streamRef
	NextToken               string
	MaxResults              *int
	ExclusiveStartShardId   string
	StreamCreationTimestamp *float64
	ShardFilter             *shardFilter
}

// listShards pages the shards. The next token carries the stream name, the
// last shard id returned and the filter, so a continuation needs no other
// parameter.
func (s *Service) listShards(in listShardsInput) (any, error) {
	ref, after, filter := in.streamRef, in.ExclusiveStartShardId, in.ShardFilter
	if in.NextToken != "" {
		if ref.StreamName != "" || ref.StreamARN != "" || after != "" || filter != nil {
			return nil, errInvalidArgument("NextToken cannot be combined with StreamName, StreamARN, ExclusiveStartShardId or ShardFilter.")
		}
		var err error
		if ref.StreamName, after, filter, err = decodeShardsToken(in.NextToken); err != nil {
			return nil, err
		}
	}
	limit := defaultMaxResults
	if in.MaxResults != nil {
		limit = *in.MaxResults
	}
	if limit < 1 || limit > maxListLimit {
		return nil, errConstraint("maxResults", "Member must have value between 1 and 10000")
	}
	st, err := s.resolve(ref)
	if err != nil {
		return nil, err
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.deleted {
		return nil, s.gone(st)
	}
	keep, filterAfter, err := filter.keep(st)
	if err != nil {
		return nil, err
	}
	if filterAfter != "" && (after == "" || filterAfter > after) {
		after = filterAfter
	}
	page, more, err := pageShards(st, after, limit, keep)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"Shards": page}
	if more {
		out["NextToken"] = encodeShardsToken(st.name, page[len(page)-1].ShardId, filter)
	}
	return out, nil
}

func encodeShardsToken(name, after string, f *shardFilter) string {
	raw := name + "|" + after
	if f != nil {
		ts := ""
		if f.Timestamp != nil {
			ts = strconv.FormatFloat(*f.Timestamp, 'f', -1, 64)
		}
		raw += "|" + f.Type + "|" + f.ShardId + "|" + ts
	}
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeShardsToken(token string) (name, after string, f *shardFilter, err error) {
	invalid := errInvalidArgument("Invalid NextToken.")
	raw, derr := base64.RawURLEncoding.DecodeString(token)
	parts := strings.Split(string(raw), "|")
	if derr != nil || (len(parts) != 2 && len(parts) != 5) || parts[0] == "" {
		return "", "", nil, invalid
	}
	if len(parts) == 5 {
		f = &shardFilter{Type: parts[2], ShardId: parts[3]}
		if parts[4] != "" {
			ts, perr := strconv.ParseFloat(parts[4], 64)
			if perr != nil {
				return "", "", nil, invalid
			}
			f.Timestamp = &ts
		}
	}
	return parts[0], parts[1], f, nil
}
