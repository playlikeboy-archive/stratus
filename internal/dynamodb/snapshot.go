package dynamodb

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

// snapshotFormat is the version of what Snapshot writes. Restore reads only
// this one: a state written by another version is refused, never half read.
const snapshotFormat = 1

type snapshot struct {
	Format int             `json:"format"`
	Tables []tableSnapshot `json:"tables"`
	// Streams are the streams of the kept tables, deleted tables' included;
	// Seq is the latest sequence number given.
	Streams []streamSnapshot `json:"streams,omitempty"`
	Seq     uint64           `json:"seq,omitempty"`
}

type streamSnapshot struct {
	ARN        string             `json:"arn"`
	Label      string             `json:"label"`
	Table      string             `json:"table"`
	ViewType   string             `json:"viewType"`
	KeySchema  []keySchemaElement `json:"keySchema"`
	Created    time.Time          `json:"created"`
	ShardID    string             `json:"shardId"`
	Region     string             `json:"region"`
	Enabled    bool               `json:"enabled"`
	DisabledAt time.Time          `json:"disabledAt,omitzero"`
	First      uint64             `json:"first"`
	Next       uint64             `json:"next"`
	Horizon    uint64             `json:"horizon"`
	Records    []recordSnapshot   `json:"records"`
}

type recordSnapshot struct {
	At     time.Time    `json:"at"`
	Record StreamRecord `json:"record"`
}

type tableSnapshot struct {
	Spec      TableSpec   `json:"spec"`
	ARN       string      `json:"arn"`
	ID        string      `json:"id"`
	CreatedAt time.Time   `json:"createdAt"`
	TTL       string      `json:"ttl,omitempty"` // the TTL attribute now, which UpdateTimeToLive may have changed
	Items     []attr.Item `json:"items"`

	Tags               map[string]string `json:"tags,omitempty"`
	DeletionProtection bool              `json:"deletionProtection,omitempty"`
	PayPerRequestAt    time.Time         `json:"payPerRequestAt,omitzero"`
	Throughput         throughputChanges `json:"throughput,omitzero"`
	StreamARN          string            `json:"streamArn,omitempty"` // the table's latest stream
}

// Snapshot returns every table with its items, for Restore to bring back in
// another emulator.
// keep says which resources, by name, to include; nil includes every one.
func (s *Service) Snapshot(keep func(name string) bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Format: snapshotFormat, Tables: make([]tableSnapshot, 0, len(s.tables))}
	for name, t := range s.tables {
		if keep != nil && !keep(name) {
			continue
		}
		ts := tableSnapshot{
			Spec: t.spec, ARN: t.arn, ID: t.id, CreatedAt: t.createdAt, TTL: t.ttl, Items: t.all(),
			Tags: t.tags, DeletionProtection: t.deletionProtection, PayPerRequestAt: t.payPerRequestAt,
			Throughput: t.throughput,
		}
		if t.stream != nil {
			ts.StreamARN = t.stream.arn
		}
		snap.Tables = append(snap.Tables, ts)
	}
	sort.Slice(snap.Tables, func(i, j int) bool { return snap.Tables[i].Spec.Name < snap.Tables[j].Spec.Name })
	snap.Seq = s.seq
	for _, st := range s.sortedStreams("") {
		if keep != nil && !keep(st.table) {
			continue
		}
		ss := streamSnapshot{
			ARN: st.arn, Label: st.label, Table: st.table, ViewType: st.viewType, KeySchema: st.keySchema,
			Created: st.created, ShardID: st.shardID, Region: st.region, Enabled: st.enabled,
			DisabledAt: st.disabledAt, First: st.first, Next: st.next, Horizon: st.horizon,
			Records: make([]recordSnapshot, 0, len(st.records)),
		}
		for _, r := range st.records {
			ss.Records = append(ss.Records, recordSnapshot{At: r.at, Record: r.record})
		}
		snap.Streams = append(snap.Streams, ss)
	}
	return json.Marshal(snap)
}

// Restore replaces every table with those of a snapshot.
// keep says which resources of the snapshot, by name, to bring back; nil brings every one.
func (s *Service) Restore(data []byte, keep func(name string) bool) error {
	kept := func(name string) bool { return keep == nil || keep(name) }
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("reading the DynamoDB state: %w", err)
	}
	if snap.Format != snapshotFormat {
		return fmt.Errorf("the DynamoDB state is in format %d; this stratus reads format %d", snap.Format, snapshotFormat)
	}
	streams := make(map[string]*stream, len(snap.Streams))
	for _, ss := range snap.Streams {
		if !kept(ss.Table) {
			continue
		}
		st := &stream{
			arn: ss.ARN, label: ss.Label, table: ss.Table, viewType: ss.ViewType, keySchema: ss.KeySchema,
			created: ss.Created, shardID: ss.ShardID, region: ss.Region, enabled: ss.Enabled,
			disabledAt: ss.DisabledAt, first: ss.First, next: ss.Next, horizon: ss.Horizon,
			watchers: map[chan struct{}]struct{}{},
		}
		for _, r := range ss.Records {
			seq, ok := parseSeq(r.Record.DynamoDB.SequenceNumber)
			if !ok {
				return fmt.Errorf("reading the DynamoDB state: stream %s has a record with the sequence number %q",
					ss.ARN, r.Record.DynamoDB.SequenceNumber)
			}
			st.records = append(st.records, storedRecord{seq: seq, at: r.At, record: r.Record})
		}
		streams[st.arn] = st
	}
	tables := make(map[string]*table, len(snap.Tables))
	for _, ts := range snap.Tables {
		if !kept(ts.Spec.Name) {
			continue
		}
		t := newTable(ts.Spec, ts.ARN, ts.ID, ts.CreatedAt)
		t.ttl = ts.TTL
		if ts.Tags != nil {
			t.tags = ts.Tags
		}
		t.deletionProtection, t.payPerRequestAt, t.throughput = ts.DeletionProtection, ts.PayPerRequestAt, ts.Throughput
		t.stream = streams[ts.StreamARN]
		for _, item := range ts.Items {
			t.put(item)
		}
		tables[ts.Spec.Name] = t
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tables = tables
	for _, st := range s.streams {
		st.wake()
	}
	s.streams = streams
	s.seq = snap.Seq
	return nil
}
