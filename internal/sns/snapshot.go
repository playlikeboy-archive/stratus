package sns

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"time"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

type snapshot struct {
	Format int             `json:"format"`
	SubSeq uint64          `json:"subSeq"`
	Topics []topicSnapshot `json:"topics"`
}

type topicSnapshot struct {
	Name          string                 `json:"name"`
	FIFO          bool                   `json:"fifo,omitempty"`
	CreatedAt     time.Time              `json:"createdAt"`
	Attributes    map[string]string      `json:"attributes,omitempty"`
	Tags          map[string]string      `json:"tags,omitempty"`
	Deleted       int                    `json:"deleted,omitempty"`
	Sequence      uint64                 `json:"sequence,omitempty"`
	Dedup         []dedupSnapshot        `json:"dedup,omitempty"`
	Subscriptions []subscriptionSnapshot `json:"subscriptions,omitempty"`
}

type dedupSnapshot struct {
	Key     string        `json:"key"`
	Output  PublishOutput `json:"output"`
	Expires time.Time     `json:"expires"`
}

type subscriptionSnapshot struct {
	Seq           uint64            `json:"seq"`
	ARN           string            `json:"arn"`
	Protocol      string            `json:"protocol"`
	Endpoint      string            `json:"endpoint"`
	Owner         string            `json:"owner"`
	Pending       bool              `json:"pending,omitempty"`
	Token         string            `json:"token,omitempty"`
	Authenticated bool              `json:"authenticated,omitempty"`
	Raw           bool              `json:"raw,omitempty"`
	FilterPolicy  string            `json:"filterPolicy,omitempty"`
	FilterScope   string            `json:"filterScope,omitempty"`
	Attributes    map[string]string `json:"attributes,omitempty"`
}

// Snapshot returns every topic with its subscriptions, for Restore to bring
// back in another emulator. keep says which topics, by name, to include; nil
// includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, SubSeq: s.subSeq, Topics: []topicSnapshot{}}
	for _, t := range s.topics {
		if keep != nil && !keep(t.name) {
			continue
		}
		ts := topicSnapshot{
			Name: t.name, FIFO: t.fifo, CreatedAt: t.createdAt, Attributes: maps.Clone(t.attrs),
			Tags: maps.Clone(t.tags), Deleted: t.deleted, Sequence: t.sequence,
		}
		for _, r := range t.dedup.order {
			if e, ok := t.dedup.seen[r.key]; ok && e.expires.Equal(r.expires) {
				ts.Dedup = append(ts.Dedup, dedupSnapshot{Key: r.key, Output: e.out, Expires: e.expires})
			}
		}
		for _, sub := range s.subsOfLocked(t) {
			ts.Subscriptions = append(ts.Subscriptions, subscriptionSnapshot{
				Seq: sub.seq, ARN: sub.arn, Protocol: sub.protocol, Endpoint: sub.endpoint, Owner: sub.owner,
				Pending: sub.pending, Token: sub.token, Authenticated: sub.authenticated, Raw: sub.raw,
				FilterPolicy: sub.filterJSON, FilterScope: sub.filterScope, Attributes: maps.Clone(sub.attrs),
			})
		}
		snap.Topics = append(snap.Topics, ts)
	}
	sort.Slice(snap.Topics, func(i, j int) bool { return snap.Topics[i].Name < snap.Topics[j].Name })
	return json.Marshal(snap)
}

// Restore replaces every topic and subscription with those of a snapshot.
// keep says which topics of the snapshot, by name, to bring back; nil brings
// every one.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the SNS state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the SNS state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	topics := map[string]*topic{}
	subs := map[string]*subscription{}
	for _, ts := range snap.Topics {
		if keep != nil && !keep(ts.Name) {
			continue
		}
		t := newTopic(s.TopicARN(ts.Name), ts.Name, ts.FIFO, ts.CreatedAt)
		maps.Copy(t.attrs, ts.Attributes)
		maps.Copy(t.tags, ts.Tags)
		t.deleted, t.sequence = ts.Deleted, ts.Sequence
		for _, d := range ts.Dedup {
			if t.dedup.seen == nil {
				t.dedup.seen = map[string]dedupEntry{}
			}
			t.dedup.seen[d.Key] = dedupEntry{out: d.Output, expires: d.Expires}
			t.dedup.order = append(t.dedup.order, dedupRecord{key: d.Key, expires: d.Expires})
		}
		for _, ss := range ts.Subscriptions {
			sub := &subscription{
				seq: ss.Seq, arn: ss.ARN, topicARN: t.arn, protocol: ss.Protocol, endpoint: ss.Endpoint,
				owner: ss.Owner, pending: ss.Pending, token: ss.Token, authenticated: ss.Authenticated, raw: ss.Raw,
				filterJSON: ss.FilterPolicy, filterScope: ss.FilterScope, attrs: maps.Clone(ss.Attributes),
			}
			if sub.attrs == nil {
				sub.attrs = map[string]string{}
			}
			if sub.filterJSON != "" {
				policy, err := parseFilterPolicy(sub.filterJSON, sub.filterScope == scopeMessageBody)
				if err != nil {
					return fmt.Errorf("the SNS state: subscription %s: %w", sub.arn, err)
				}
				sub.filter = policy
			}
			subs[sub.arn] = sub
		}
		topics[ts.Name] = t
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics, s.subs, s.subSeq = topics, subs, snap.SubSeq
	return nil
}
