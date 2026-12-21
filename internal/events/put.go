package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

const (
	maxPutEntries = 10
	// maxPutBytes bounds the size of a PutEvents request's entries, counted as
	// EventBridge counts it: their total "must be less than 1 MB (1,048,576
	// bytes)" (API_PutEvents; eb-putevents.html, "Calculating PutEvents event
	// entry size").
	maxPutBytes = 1 << 20
	// timeFormat is the event's "time": UTC to the second.
	timeFormat = "2006-01-02T15:04:05Z"
)

// Entry is one event to put on a bus.
type Entry struct {
	Source     string
	DetailType string
	// Detail is a JSON object.
	Detail    string
	Resources []string
	// EventBusName is a bus name or ARN; empty is the default bus.
	EventBusName string
	// Time is the event's time; zero is now.
	Time time.Time
}

// EntryResult is the outcome of one entry: an event id, or an error code.
type EntryResult struct {
	EventID      string
	ErrorCode    string
	ErrorMessage string
}

// PutEventsResult is the outcome of PutEvents, an entry per entry put.
type PutEventsResult struct {
	FailedEntryCount int
	Entries          []EntryResult
}

// envelope is an event as EventBridge delivers it, with its fields in
// EventBridge's order.
type envelope struct {
	Version    string          `json:"version"`
	ID         string          `json:"id"`
	DetailType string          `json:"detail-type"`
	Source     string          `json:"source"`
	Account    string          `json:"account"`
	Time       string          `json:"time"`
	Region     string          `json:"region"`
	Resources  []string        `json:"resources"`
	Detail     json.RawMessage `json:"detail,omitempty"`
}

// event is an accepted event, ready to match and deliver.
type event struct {
	id       string
	raw      []byte // the envelope as JSON
	noDetail []byte // the envelope without the detail
	decoded  any    // raw decoded, numbers as json.Number
	ingested time.Time
}

func (s *Service) newEvent(source, detailType string, detail json.RawMessage, resources []string, at time.Time) (*event, error) {
	now := s.clock.Now()
	if at.IsZero() {
		at = now
	}
	if resources == nil {
		resources = []string{}
	}
	env := envelope{
		Version: "0", ID: awsapi.NewID(), DetailType: detailType, Source: source,
		Account: s.identity.Account, Time: at.UTC().Format(timeFormat), Region: s.identity.Region,
		Resources: resources, Detail: json.RawMessage(compact(detail)),
	}
	raw, err := marshal(env)
	if err != nil {
		return nil, err
	}
	env.Detail = nil
	noDetail, err := marshal(env)
	if err != nil {
		return nil, err
	}
	decoded, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	return &event{id: env.ID, raw: raw, noDetail: noDetail, decoded: decoded, ingested: now}, nil
}

func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("unexpected data after the JSON value")
	}
	return v, nil
}

// PutEvents puts events on buses, for publishers inside the emulator. Unlike
// the API it accepts sources that start with "aws.", which AWS services use.
// Each event is delivered to the targets of the rules it matches before
// PutEvents returns.
func (s *Service) PutEvents(entries []Entry) (PutEventsResult, error) {
	return s.putEvents(entries, true)
}

func (s *Service) putEvents(entries []Entry, trusted bool) (PutEventsResult, error) {
	if len(entries) == 0 {
		return PutEventsResult{}, errValidation("1 validation error detected: Value null at 'entries' failed to satisfy constraint: Member must not be null")
	}
	if len(entries) > maxPutEntries {
		return PutEventsResult{}, errValidation("1 validation error detected: Value at 'entries' failed to satisfy constraint: Member must have length less than or equal to 10")
	}
	size := 0
	for _, e := range entries {
		size += entrySize(e)
	}
	if size >= maxPutBytes {
		return PutEventsResult{}, errValidation("Total size of the entries in the request is over the limit.")
	}
	out := PutEventsResult{Entries: make([]EntryResult, len(entries))}
	for i, e := range entries {
		ev, busName, code, msg := s.acceptEntry(e, trusted)
		if code != "" {
			out.Entries[i] = EntryResult{ErrorCode: code, ErrorMessage: msg}
			out.FailedEntryCount++
			continue
		}
		out.Entries[i] = EntryResult{EventID: ev.id}
		s.route(ev, busName, map[string]bool{})
	}
	return out, nil
}

// entrySize is an entry's size as EventBridge counts it against the limit:
// 14 bytes for a Time if one is given, and the UTF-8 bytes of the Source,
// DetailType, Detail and each resource.
func entrySize(e Entry) int {
	n := 0
	if !e.Time.IsZero() {
		n += 14
	}
	n += len(e.Source) + len(e.DetailType) + len(e.Detail)
	for _, r := range e.Resources {
		n += len(r)
	}
	return n
}

// acceptEntry validates an entry and builds its event; a failure is an
// error code and message for the entry.
func (s *Service) acceptEntry(e Entry, trusted bool) (*event, string, string, string) {
	const invalid = "InvalidArgument"
	switch {
	case e.Source == "":
		return nil, "", invalid, "Parameter Source is not valid. Reason: Source is a required argument."
	case e.DetailType == "":
		return nil, "", invalid, "Parameter DetailType is not valid. Reason: DetailType is a required argument."
	case e.Detail == "":
		return nil, "", invalid, "Parameter Detail is not valid. Reason: Detail is a required argument."
	case utf8.RuneCountInString(e.Source) > 256:
		return nil, "", invalid, "Parameter Source is not valid. Reason: Source is longer than 256 characters."
	case utf8.RuneCountInString(e.DetailType) > 128:
		return nil, "", invalid, "Parameter DetailType is not valid. Reason: DetailType is longer than 128 characters."
	case !trusted && strings.HasPrefix(e.Source, "aws."):
		return nil, "", "NotAuthorizedForSourceException", "Not authorized for the source."
	}
	detail, err := decodeJSON([]byte(e.Detail))
	if _, isObject := detail.(map[string]any); err != nil || !isObject {
		return nil, "", "MalformedDetail", "Detail is malformed."
	}
	for _, r := range e.Resources {
		if r == "" {
			return nil, "", invalid, "Parameter Resources is not valid. Reason: a resource is empty."
		}
	}
	s.mu.Lock()
	b, lookupErr := s.busLocked(e.EventBusName)
	s.mu.Unlock()
	if lookupErr != nil {
		var apiErr *awsapi.Error
		if errors.As(lookupErr, &apiErr) {
			return nil, "", apiErr.Code, apiErr.Message
		}
		return nil, "", "InternalFailure", lookupErr.Error()
	}
	ev, err := s.newEvent(e.Source, e.DetailType, json.RawMessage(e.Detail), e.Resources, e.Time)
	if err != nil {
		return nil, "", "InternalFailure", err.Error()
	}
	return ev, b.name, "", ""
}

// job is one event for one target, prepared under the lock and delivered
// once it is released.
type job struct {
	ev       *event
	target   Target
	ruleARN  string
	delivery Delivery
	err      error // the input could not be made: the delivery fails
}

// route delivers an event to the targets of the rules of a bus that match
// it. visited holds the buses on the current delivery path, so cycles stop
// without suppressing sibling or diamond paths to the same bus.
func (s *Service) route(ev *event, busName string, visited map[string]bool) {
	if visited[busName] {
		return
	}
	visited[busName] = true
	defer delete(visited, busName)
	s.mu.Lock()
	b, ok := s.buses[busName]
	var jobs []job
	if ok {
		for _, r := range sortedRules(b.rules) {
			if !r.enabled() || r.compiled == nil || !r.compiled.matches(ev.decoded) {
				continue
			}
			jobs = append(jobs, s.jobsLocked(ev, r)...)
		}
	}
	s.mu.Unlock()
	s.deliver(jobs, visited)
}

// jobsLocked prepares the deliveries of an event to every target of a rule.
func (s *Service) jobsLocked(ev *event, r *rule) []job {
	jobs := make([]job, 0, len(r.targets))
	for _, t := range r.targets {
		j := job{ev: ev, target: t, ruleARN: r.arn}
		input, err := s.inputFor(ev, r, t)
		j.err = err
		j.delivery = Delivery{
			TargetARN: t.Arn, TargetID: t.ID, RuleARN: r.arn, RoleARN: t.RoleArn,
			Input: input, EventID: ev.id, PartitionKey: ev.id,
		}
		if t.SqsParameters != nil {
			j.delivery.MessageGroupID = t.SqsParameters.MessageGroupID
		}
		if t.KinesisParameters != nil && t.KinesisParameters.PartitionKeyPath != "" {
			if v, ok := selectRaw(ev.raw, t.KinesisParameters.PartitionKeyPath); ok {
				j.delivery.PartitionKey = render(v, false, false)
			}
		}
		jobs = append(jobs, j)
	}
	return jobs
}

func (s *Service) inputFor(ev *event, r *rule, t Target) (string, error) {
	switch {
	case t.Input != "":
		return t.Input, nil
	case t.InputPath != "":
		v, ok := selectRaw(ev.raw, t.InputPath)
		if !ok {
			return "", errors.New("the InputPath " + t.InputPath + " selects nothing in the event")
		}
		return compact(v), nil
	case t.InputTransformer != nil:
		return t.InputTransformer.transform(transformContext{
			ruleARN: r.arn, ruleName: r.name, ingested: ev.ingested, event: ev.raw, eventNoDetail: ev.noDetail,
		}), nil
	}
	return string(ev.raw), nil
}

// deliver hands each job to its target; the lock must not be held.
func (s *Service) deliver(jobs []job, visited map[string]bool) {
	for _, j := range jobs {
		err := j.err
		if err == nil {
			err = s.deliverOne(j, visited)
		}
		if err != nil {
			s.deadLetter(j, err)
		}
	}
}

func (s *Service) deliverOne(j job, visited map[string]bool) error {
	service, resource := arnParts(j.target.Arn)
	if service == "events" && strings.HasPrefix(resource, "event-bus/") {
		name, err := s.busNameOf(j.target.Arn)
		if err != nil {
			return err
		}
		s.mu.Lock()
		_, exists := s.buses[name]
		s.mu.Unlock()
		if !exists {
			return errNotFound("Event bus " + name + " does not exist.")
		}
		// The event goes on as it is: its id and time stay.
		s.route(j.ev, name, visited)
		return nil
	}
	fn := s.targetFunc(service)
	if fn == nil {
		return nil // accepted, not delivered: a service the emulator does not deliver to
	}
	return fn(context.Background(), j.delivery)
}

// deadLetter sends an event a target could not take to the target's
// dead-letter queue, with the attributes EventBridge sets.
func (s *Service) deadLetter(j job, cause error) {
	if j.target.DeadLetterConfig == nil || j.target.DeadLetterConfig.Arn == "" {
		return
	}
	service, _ := arnParts(j.target.DeadLetterConfig.Arn)
	fn := s.targetFunc(service)
	if fn == nil {
		return
	}
	code, message := "InternalFailure", cause.Error()
	var apiErr *awsapi.Error
	if errors.As(cause, &apiErr) {
		code, message = apiErr.Code, apiErr.Message
	}
	_ = fn(context.Background(), Delivery{
		TargetARN: j.target.DeadLetterConfig.Arn, TargetID: j.target.ID, RuleARN: j.ruleARN,
		Input: string(j.ev.raw), EventID: j.ev.id, PartitionKey: j.ev.id,
		Attributes: map[string]string{
			"RULE_ARN":                  j.ruleARN,
			"TARGET_ARN":                j.target.Arn,
			"ERROR_CODE":                code,
			"ERROR_MESSAGE":             message,
			"EXHAUSTED_RETRY_CONDITION": "MaximumRetryAttempts",
			"RETRY_ATTEMPTS":            "0",
		},
	})
}

// arnParts returns the service and resource of an ARN.
func arnParts(arn string) (service, resource string) {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 {
		return "", ""
	}
	return parts[2], parts[5]
}
