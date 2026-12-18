package lambda

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Event source kinds.
const (
	sourceSQS      = "sqs"
	sourceKinesis  = "kinesis"
	sourceDynamoDB = "dynamodb"
)

// mapping is an event source mapping. Its settings change under the
// service's lock, and its poller is restarted to take them; its checkpoints
// are written by its poller under the lock.
type mapping struct {
	UUID                  string            `json:"uuid"`
	FunctionName          string            `json:"functionName"`
	Qualifier             string            `json:"qualifier,omitempty"`
	EventSourceArn        string            `json:"eventSourceArn"`
	Kind                  string            `json:"kind"`
	BatchSize             int               `json:"batchSize"`
	Window                int               `json:"window,omitempty"`
	StartingPosition      string            `json:"startingPosition,omitempty"`
	StartingTimestamp     *time.Time        `json:"startingTimestamp,omitempty"`
	Enabled               bool              `json:"enabled"`
	LastModified          time.Time         `json:"lastModified"`
	FunctionResponseTypes []string          `json:"functionResponseTypes,omitempty"`
	MaxRetries            int               `json:"maxRetries"`
	MaxRecordAge          int               `json:"maxRecordAge"`
	Bisect                bool              `json:"bisect,omitempty"`
	OnFailure             string            `json:"onFailure,omitempty"`
	Parallelization       int               `json:"parallelization,omitempty"`
	TumblingWindow        int               `json:"tumblingWindow,omitempty"`
	FilterCriteria        json.RawMessage   `json:"filterCriteria,omitempty"`
	ScalingConfig         json.RawMessage   `json:"scalingConfig,omitempty"`
	Tags                  map[string]string `json:"tags,omitempty"`
	// Checkpoints are the sequence number of the last record handled, by
	// shard; a DynamoDB stream has the one shard "stream".
	Checkpoints map[string]string `json:"checkpoints,omitempty"`
	LastResult  string            `json:"lastResult,omitempty"`

	// iterators are the LATEST positions taken at creation, by shard.
	iterators map[string]string
	cancel    context.CancelFunc
	done      chan struct{}
}

type mappingInput struct {
	EventSourceArn                 string
	FunctionName                   string
	Enabled                        *bool
	BatchSize                      *int
	MaximumBatchingWindowInSeconds *int
	StartingPosition               string
	StartingPositionTimestamp      *float64
	DestinationConfig              *destinationConfig
	MaximumRecordAgeInSeconds      *int
	BisectBatchOnFunctionError     *bool
	MaximumRetryAttempts           *int
	ParallelizationFactor          *int
	TumblingWindowInSeconds        *int
	FunctionResponseTypes          []string
	FilterCriteria                 json.RawMessage
	ScalingConfig                  json.RawMessage
	Tags                           map[string]string
}

type mappingOutput struct {
	UUID                           string
	BatchSize                      int
	MaximumBatchingWindowInSeconds int
	ParallelizationFactor          *int `json:",omitempty"`
	EventSourceArn                 string
	FunctionArn                    string //nolint:revive // the wire name
	LastModified                   float64
	LastProcessingResult           string `json:",omitempty"`
	State                          string
	StateTransitionReason          string
	StartingPosition               string             `json:",omitempty"`
	StartingPositionTimestamp      *float64           `json:",omitempty"`
	DestinationConfig              *destinationConfig `json:",omitempty"`
	MaximumRecordAgeInSeconds      *int               `json:",omitempty"`
	BisectBatchOnFunctionError     *bool              `json:",omitempty"`
	MaximumRetryAttempts           *int               `json:",omitempty"`
	TumblingWindowInSeconds        *int               `json:",omitempty"`
	FunctionResponseTypes          []string
	FilterCriteria                 json.RawMessage `json:",omitempty"`
	ScalingConfig                  json.RawMessage `json:",omitempty"`
	EventSourceMappingArn          string          //nolint:revive // the wire name
}

func (s *Service) mappingOut(m *mapping, state string) mappingOutput {
	arn := s.functionARN(m.FunctionName)
	if m.Qualifier != "" {
		arn += ":" + m.Qualifier
	}
	if state == "" {
		state = "Disabled"
		if m.Enabled {
			state = "Enabled"
		}
	}
	out := mappingOutput{
		UUID: m.UUID, BatchSize: m.BatchSize, MaximumBatchingWindowInSeconds: m.Window,
		EventSourceArn: m.EventSourceArn, FunctionArn: arn,
		LastModified: float64(m.LastModified.UnixMilli()) / 1000, State: state, StateTransitionReason: "USER_INITIATED",
		FunctionResponseTypes: nonNil(slices.Clone(m.FunctionResponseTypes)), FilterCriteria: m.FilterCriteria,
		ScalingConfig:         m.ScalingConfig,
		EventSourceMappingArn: s.identity.ARN("lambda", "event-source-mapping:"+m.UUID),
	}
	if m.Kind != sourceSQS {
		out.LastProcessingResult = cmp.Or(m.LastResult, "No records processed")
		out.StartingPosition = m.StartingPosition
		if m.StartingTimestamp != nil {
			ts := float64(m.StartingTimestamp.UnixMilli()) / 1000
			out.StartingPositionTimestamp = &ts
		}
		p, retries, age, bisect, tumbling := max(m.Parallelization, 1), m.MaxRetries, m.MaxRecordAge, m.Bisect, m.TumblingWindow
		out.ParallelizationFactor, out.MaximumRetryAttempts, out.MaximumRecordAgeInSeconds = &p, &retries, &age
		out.BisectBatchOnFunctionError, out.TumblingWindowInSeconds = &bisect, &tumbling
		out.DestinationConfig = &destinationConfig{OnFailure: &destination{m.OnFailure}}
		if m.OnFailure == "" {
			out.DestinationConfig.OnFailure = &destination{}
		}
	}
	return out
}

// sourceOf checks an event source ARN and says what kind it is.
func (s *Service) sourceOf(arn string) (string, error) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" {
		return "", errInvalidParameter("1 validation error detected: Value '" + arn + "' at 'eventSourceArn' failed to satisfy constraint")
	}
	if parts[3] != s.identity.Region || parts[4] != s.identity.Account {
		return "", errInvalidParameter("The event source " + arn + " is in another account or region than this emulator's")
	}
	resource := parts[5]
	switch parts[2] {
	case "sqs":
		if s.cfg.SQS == nil || !s.cfg.SQS.Exists(resource) {
			return "", errInvalidParameter("Error occurred while ReceiveMessage. SQS Error Code: AWS.SimpleQueueService.NonExistentQueue. SQS Error Message: The specified queue does not exist.")
		}
		return sourceSQS, nil
	case "kinesis":
		name, ok := strings.CutPrefix(resource, "stream/")
		if !ok || strings.Contains(name, "/") {
			return "", errInvalidParameter("stratus reads Kinesis streams by their stream ARN; consumers (enhanced fan-out) are not supported as event sources")
		}
		if s.cfg.Kinesis == nil {
			return "", errInvalidParameter("Stream not found: " + arn)
		}
		if _, ok := s.cfg.Kinesis.ShardCount(name); !ok {
			return "", errInvalidParameter("Stream not found: " + arn)
		}
		return sourceKinesis, nil
	case "dynamodb":
		if !strings.Contains(resource, "/stream/") || s.cfg.DynamoDB == nil {
			return "", errInvalidParameter("Stream not found: " + arn)
		}
		if _, err := s.cfg.DynamoDB.Stream(arn); err != nil {
			return "", errInvalidParameter("Stream not found: " + arn)
		}
		return sourceDynamoDB, nil
	}
	return "", errInvalidParameter("Unrecognized event source, must be kinesis, dynamodb stream or sqs. stratus does not emulate the event source " + arn)
}

// checkMappingSettings validates a mapping's settings for its kind.
func checkMappingSettings(m *mapping) error {
	maxBatch := 10000
	if m.Kind == sourceSQS && strings.HasSuffix(m.EventSourceArn, ".fifo") {
		maxBatch = 10
	}
	if m.BatchSize < 1 || m.BatchSize > maxBatch {
		return errInvalidParameter("BatchSize must be between 1 and " + strconv.Itoa(maxBatch))
	}
	if m.Window < 0 || m.Window > 300 {
		return errInvalidParameter("MaximumBatchingWindowInSeconds must be between 0 and 300")
	}
	if m.Kind == sourceSQS && m.BatchSize > 10 && m.Window < 1 {
		return errInvalidParameter("Maximum batch window in seconds must be greater than 0 if maximum batch size is greater than 10")
	}
	for _, t := range m.FunctionResponseTypes {
		if t != "ReportBatchItemFailures" {
			return errInvalidParameter("1 validation error detected: Value '[" + t + "]' at 'functionResponseTypes' failed to satisfy constraint: Member must satisfy enum value set: [ReportBatchItemFailures]")
		}
	}
	if m.Kind == sourceSQS {
		return nil
	}
	if m.MaxRetries < -1 || m.MaxRetries > 10000 {
		return errInvalidParameter("MaximumRetryAttempts must be between -1 and 10000")
	}
	if m.MaxRecordAge != -1 && (m.MaxRecordAge < 60 || m.MaxRecordAge > 604800) {
		return errInvalidParameter("MaximumRecordAgeInSeconds must be -1 or between 60 and 604800")
	}
	if m.OnFailure != "" {
		if err := checkDestination(m.OnFailure); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) createMapping(in mappingInput) (mappingOutput, error) {
	if in.FunctionName == "" || in.EventSourceArn == "" {
		return mappingOutput{}, errInvalidParameter("FunctionName and EventSourceArn are required: stratus emulates event source mappings of SQS queues, Kinesis streams and DynamoDB streams")
	}
	kind, err := s.sourceOf(in.EventSourceArn)
	if err != nil {
		return mappingOutput{}, err
	}
	name, qualifier, err := s.parseFunctionRef(in.FunctionName)
	if err != nil {
		return mappingOutput{}, err
	}
	m := &mapping{
		UUID: awsapi.NewID(), FunctionName: name, Qualifier: qualifier, EventSourceArn: in.EventSourceArn, Kind: kind,
		Enabled: in.Enabled == nil || *in.Enabled, MaxRetries: -1, MaxRecordAge: -1, Checkpoints: map[string]string{},
		Tags: maps.Clone(in.Tags), StartingPosition: in.StartingPosition,
	}
	m.BatchSize = 100
	if kind == sourceSQS {
		m.BatchSize = 10
		if in.StartingPosition != "" {
			return mappingOutput{}, errInvalidParameter("StartingPosition is not valid for an SQS event source")
		}
	} else {
		switch in.StartingPosition {
		case "TRIM_HORIZON", "LATEST":
		case "AT_TIMESTAMP":
			if kind != sourceKinesis || in.StartingPositionTimestamp == nil {
				return mappingOutput{}, errInvalidParameter("AT_TIMESTAMP needs StartingPositionTimestamp, and is valid for Kinesis streams only")
			}
		case "":
			return mappingOutput{}, errInvalidParameter("1 validation error detected: Value null at 'startingPosition' failed to satisfy constraint: Member must not be null")
		default:
			return mappingOutput{}, errInvalidParameter("1 validation error detected: Value '" + in.StartingPosition + "' at 'startingPosition' failed to satisfy constraint: Member must satisfy enum value set: [LATEST, AT_TIMESTAMP, TRIM_HORIZON]")
		}
		if in.StartingPositionTimestamp != nil {
			sec, frac := math.Modf(*in.StartingPositionTimestamp)
			ts := time.Unix(int64(sec), int64(frac*1e9))
			m.StartingTimestamp = &ts
		}
	}
	applyMappingInput(m, in)
	if err := checkMappingSettings(m); err != nil {
		return mappingOutput{}, err
	}
	if m.StartingPosition == "LATEST" {
		if err := s.markLatest(m); err != nil {
			return mappingOutput{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.functionLocked(name)
	if err != nil {
		return mappingOutput{}, err
	}
	if _, _, err := f.versionLocked(qualifier); err != nil {
		return mappingOutput{}, err
	}
	for _, other := range s.mappings {
		if other.EventSourceArn == m.EventSourceArn && other.FunctionName == name && other.Qualifier == qualifier {
			return mappingOutput{}, errConflict("An event source mapping with " + strings.ToUpper(kind) + " arn (\" " + m.EventSourceArn +
				" \") and function (\" " + name + " \") already exists. Please update or delete the existing mapping with UUID " + other.UUID)
		}
	}
	m.LastModified = s.now()
	s.mappings[m.UUID] = m
	if m.Enabled {
		s.startPollerLocked(m, nil)
	}
	return s.mappingOut(m, ""), nil
}

// applyMappingInput takes the settings an input gives.
func applyMappingInput(m *mapping, in mappingInput) {
	setInt := func(dst *int, src *int) {
		if src != nil {
			*dst = *src
		}
	}
	setInt(&m.BatchSize, in.BatchSize)
	setInt(&m.Window, in.MaximumBatchingWindowInSeconds)
	setInt(&m.MaxRetries, in.MaximumRetryAttempts)
	setInt(&m.MaxRecordAge, in.MaximumRecordAgeInSeconds)
	setInt(&m.Parallelization, in.ParallelizationFactor)
	setInt(&m.TumblingWindow, in.TumblingWindowInSeconds)
	if in.BisectBatchOnFunctionError != nil {
		m.Bisect = *in.BisectBatchOnFunctionError
	}
	if in.DestinationConfig != nil {
		m.OnFailure = ""
		if in.DestinationConfig.OnFailure != nil {
			m.OnFailure = in.DestinationConfig.OnFailure.Destination
		}
	}
	if in.FunctionResponseTypes != nil {
		m.FunctionResponseTypes = slices.Clone(in.FunctionResponseTypes)
	}
	if in.FilterCriteria != nil {
		m.FilterCriteria = in.FilterCriteria
	}
	if in.ScalingConfig != nil {
		m.ScalingConfig = in.ScalingConfig
	}
}

// markLatest records where LATEST is now, so that a record written after
// CreateEventSourceMapping returns is read, as in Lambda.
func (s *Service) markLatest(m *mapping) error {
	switch m.Kind {
	case sourceDynamoDB:
		info, err := s.cfg.DynamoDB.Stream(m.EventSourceArn)
		if err != nil {
			return errInvalidParameter("Stream not found: " + m.EventSourceArn)
		}
		if info.LastSequenceNumber != "" {
			m.Checkpoints[streamShard] = info.LastSequenceNumber
		}
	case sourceKinesis:
		stream := kinesisStreamName(m.EventSourceArn)
		shards, err := s.listShards(stream)
		if err != nil {
			return errInvalidParameter("Stream not found: " + m.EventSourceArn)
		}
		m.iterators = map[string]string{}
		for _, sh := range shards {
			it, err := s.shardIterator(stream, sh.ShardId, "LATEST", "", nil)
			if err != nil {
				return errInvalidParameter("Reading the stream " + m.EventSourceArn + " failed: " + err.Error())
			}
			m.iterators[sh.ShardId] = it
		}
	}
	return nil
}

func (s *Service) getMapping(id string) (mappingOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mappings[id]
	if !ok {
		return mappingOutput{}, errNotFound("The resource you requested does not exist.")
	}
	return s.mappingOut(m, ""), nil
}

func (s *Service) updateMapping(id string, in mappingInput) (mappingOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mappings[id]
	if !ok {
		return mappingOutput{}, errNotFound("The resource you requested does not exist.")
	}
	next := *m
	next.Checkpoints = m.Checkpoints
	if in.FunctionName != "" {
		name, qualifier, err := s.parseFunctionRef(in.FunctionName)
		if err != nil {
			return mappingOutput{}, err
		}
		f, err := s.functionLocked(name)
		if err != nil {
			return mappingOutput{}, err
		}
		if _, _, err := f.versionLocked(qualifier); err != nil {
			return mappingOutput{}, err
		}
		next.FunctionName, next.Qualifier = name, qualifier
	}
	if in.Enabled != nil {
		next.Enabled = *in.Enabled
	}
	applyMappingInput(&next, in)
	if err := checkMappingSettings(&next); err != nil {
		return mappingOutput{}, err
	}
	prev := m.done
	m.stopLocked()
	*m = next
	m.cancel, m.done = nil, nil
	m.LastModified = s.now()
	if m.Enabled {
		s.startPollerLocked(m, prev)
	}
	return s.mappingOut(m, ""), nil
}

func (s *Service) deleteMapping(id string) (mappingOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mappings[id]
	if !ok {
		return mappingOutput{}, errNotFound("The resource you requested does not exist.")
	}
	m.stopLocked()
	delete(s.mappings, id)
	return s.mappingOut(m, "Deleting"), nil
}

type listMappingsOutput struct {
	EventSourceMappings []mappingOutput
	NextMarker          string `json:",omitempty"`
}

func (s *Service) listMappings(sourceARN, functionRef, marker string, maxItems int) (listMappingsOutput, error) {
	name, qualifier := "", ""
	if functionRef != "" {
		var err error
		if name, qualifier, err = s.parseFunctionRef(functionRef); err != nil {
			return listMappingsOutput{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var all []*mapping
	for _, m := range s.mappings {
		if sourceARN != "" && m.EventSourceArn != sourceARN {
			continue
		}
		if name != "" && (m.FunctionName != name || (qualifier != "" && m.Qualifier != qualifier)) {
			continue
		}
		all = append(all, m)
	}
	slices.SortFunc(all, func(a, b *mapping) int { return strings.Compare(a.UUID, b.UUID) })
	outs := make([]mappingOutput, len(all))
	for i, m := range all {
		outs[i] = s.mappingOut(m, "")
	}
	items, next, err := pageOf(outs, marker, maxItems, 100)
	if err != nil {
		return listMappingsOutput{}, err
	}
	return listMappingsOutput{EventSourceMappings: nonNil(items), NextMarker: next}, nil
}

// stopLocked stops the mapping's poller; it ends after the batch it is on.
func (m *mapping) stopLocked() {
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
}

// startPollerLocked starts the mapping's poller, after the poller that ran
// before it, if any, has ended.
func (s *Service) startPollerLocked(m *mapping, after chan struct{}) {
	ctx, cancel := context.WithCancel(s.work.ctx)
	done := make(chan struct{})
	m.cancel, m.done = cancel, done
	cfg := *m
	cfg.Checkpoints = nil
	s.goLocked(func(context.Context) {
		defer close(done)
		defer cancel()
		if after != nil {
			select {
			case <-after:
			case <-ctx.Done():
				return
			}
		}
		switch cfg.Kind {
		case sourceSQS:
			s.pollQueue(ctx, m, cfg)
		case sourceKinesis:
			s.pollKinesis(ctx, m, cfg)
		case sourceDynamoDB:
			s.pollDynamoDB(ctx, m, cfg)
		}
	})
}

func (s *Service) routeMappings(q request, method string, rest []string) (int, any, error) {
	switch {
	case len(rest) == 0 && method == "POST":
		var in mappingInput
		if err := q.decode(&in); err != nil {
			return 0, nil, err
		}
		out, err := s.createMapping(in)
		return 202, out, err
	case len(rest) == 0 && method == "GET":
		out, err := s.listMappings(q.query.Get("EventSourceArn"), q.query.Get("FunctionName"), q.query.Get("Marker"), q.maxItems())
		return 200, out, err
	case len(rest) == 1 && method == "GET":
		out, err := s.getMapping(rest[0])
		return 200, out, err
	case len(rest) == 1 && method == "PUT":
		var in mappingInput
		if err := q.decode(&in); err != nil {
			return 0, nil, err
		}
		out, err := s.updateMapping(rest[0], in)
		return 202, out, err
	case len(rest) == 1 && method == "DELETE":
		out, err := s.deleteMapping(rest[0])
		return 202, out, err
	}
	return 0, nil, errUnknownOperation(method, q.r.URL.Path)
}

// checkpoint records the last record a poller handled.
func (s *Service) checkpoint(m *mapping, shard, seq string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.Checkpoints == nil {
		m.Checkpoints = map[string]string{}
	}
	m.Checkpoints[shard] = seq
}

func (s *Service) checkpointOf(m *mapping, shard string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq, ok := m.Checkpoints[shard]
	return seq, ok
}

func (s *Service) setResult(m *mapping, result string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m.LastResult = result
}

// mappingFunction is what a mapping invokes.
func mappingFunction(cfg mapping) string {
	if cfg.Qualifier != "" {
		return cfg.FunctionName + ":" + cfg.Qualifier
	}
	return cfg.FunctionName
}

// batchItemFailures reads a function's partial batch response. ok is false
// when the response is not a valid one, which fails the whole batch.
func batchItemFailures(payload []byte, ids []string) (failed []string, ok bool) {
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" || trimmed == "null" {
		return nil, true
	}
	var doc struct {
		BatchItemFailures []struct {
			ItemIdentifier *string `json:"itemIdentifier"`
		} `json:"batchItemFailures"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, false // an invalid response fails the whole batch
	}
	for _, f := range doc.BatchItemFailures {
		if f.ItemIdentifier == nil || *f.ItemIdentifier == "" || !slices.Contains(ids, *f.ItemIdentifier) {
			return nil, false
		}
		failed = append(failed, *f.ItemIdentifier)
	}
	return failed, true
}
