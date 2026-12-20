// Package dynamodb emulates Amazon DynamoDB over the awsJson1.0 protocol:
// tables with local and global secondary indexes, the item operations with
// the full expression language, batches, transactions and TTL, and, through
// StreamsAPI, DynamoDB Streams.
//
// Every operation, and every transaction as a whole, runs under one lock, so
// each is atomic. Tables are ACTIVE as soon as they are created. They are
// throttled only with EnforceCapacity, and then at their provisioned
// throughput.
package dynamodb

import (
	"slices"
	"sync"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/dynamodb/attr"
)

// Service holds every table of one emulator.
type Service struct {
	identity awsapi.Identity
	clock    clock.Clock
	// authz is set when IAM enforcement is on; nil checks nothing.
	authz awsapi.Authorizer
	// faults is set when faults can be injected; nil injects none.
	faults awsapi.FaultInjector
	// capacity is set when provisioned throughput is enforced.
	capacity bool

	mu     sync.Mutex
	tables map[string]*table
	// streams are the tables' streams by ARN, those of deleted tables and
	// disabled ones included; seq is the latest sequence number given.
	streams map[string]*stream
	seq     uint64
	// tokens are the ClientRequestTokens of the TransactWriteItems requests
	// that succeeded in the last ten minutes.
	tokens map[string]usedToken
}

func New(identity awsapi.Identity, c clock.Clock) *Service {
	return &Service{
		identity: identity, clock: c, tables: map[string]*table{}, streams: map[string]*stream{},
		tokens: map[string]usedToken{},
	}
}

func (s *Service) Name() string         { return "dynamodb" }
func (s *Service) TargetPrefix() string { return targetPrefix }

// Reset drops every table and stream.
func (s *Service) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tables = map[string]*table{}
	for _, st := range s.streams {
		st.wake()
	}
	s.streams = map[string]*stream{}
	s.tokens = map[string]usedToken{}
}

// CreateTable creates a table, ACTIVE at once. It fails with a
// ValidationException for an invalid spec and a ResourceInUseException when
// the table exists.
func (s *Service) CreateTable(spec TableSpec) error {
	_, err := s.createTable(spec)
	return err
}

func (s *Service) createTable(spec TableSpec) (*table, error) {
	norm, err := spec.normalised()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tables[norm.Name]; ok {
		return nil, errTableInUse(norm.Name)
	}
	t := newTable(norm, s.identity.ARN("dynamodb", "table/"+norm.Name), awsapi.NewID(), s.clock.Now())
	s.tables[norm.Name] = t
	if norm.StreamViewType != "" {
		s.enableStream(t, norm.StreamViewType)
	}
	return t, nil
}

// table returns the table a request names, by its name or its ARN; the
// caller holds the lock.
func (s *Service) table(ref string) (*table, error) {
	if ref == "" {
		return nil, errValidation("1 validation error detected: Value null at 'tableName' failed to satisfy " +
			"constraint: Member must not be null")
	}
	name, err := s.tableName(ref)
	if err != nil {
		return nil, err
	}
	t, ok := s.tables[name]
	if !ok {
		return nil, errTableNotFound(name)
	}
	return t, nil
}

func (s *Service) tableNames() []string {
	names := make([]string, 0, len(s.tables))
	for name := range s.tables {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// ExpireTTL deletes the items whose TTL attribute is in the past by the
// service's clock and returns how many it deleted. DynamoDB does this in the
// background; the emulator does it only when asked, so tests stay
// deterministic. A deletion writes a REMOVE record, by DynamoDB's service
// identity, to the table's stream. Like DynamoDB it ignores a TTL attribute that is not a
// number, and one more than five years in the past.
func (s *Service) ExpireTTL() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now().Unix()
	oldest := attr.NumberFromInt(now - 5*365*24*3600)
	cutoff := attr.NumberFromInt(now)
	deleted := 0
	for _, t := range s.tables {
		if t.ttl == "" {
			continue
		}
		for _, item := range t.all() {
			v, ok := item[t.ttl]
			if !ok || v.Type != attr.N {
				continue
			}
			if n := v.Number(); n.Cmp(cutoff) < 0 && n.Cmp(oldest) >= 0 {
				t.remove(t.keyOf(item))
				s.emit(t, item, nil, ttlIdentity)
				deleted++
			}
		}
	}
	return deleted
}
