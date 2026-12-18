package manifest

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/events"
)

// EventBridge is the event buses with their rules and targets.
type EventBridge struct {
	// Persistence keeps every bus with its rules across a restart of an
	// emulator given -state-dir; unset, it follows the manifest's.
	Persistence *bool      `yaml:"persistence"`
	Buses       []EventBus `yaml:"buses"`
}

// EventBus is a bus; "default" always exists and may be listed to add rules.
type EventBus struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description"`
	Rules       []EventRule `yaml:"rules"`
	// Persistence keeps this bus with its rules across a restart of an
	// emulator given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

// EventRule is a rule with an event pattern, a schedule (default bus only),
// or both.
type EventRule struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
	// EventPattern is the pattern as YAML or as a JSON string.
	EventPattern JSONText `yaml:"eventPattern"`
	// Schedule is a rate(...) or cron(...) expression.
	Schedule string `yaml:"schedule"`
	// State is ENABLED (the default) or DISABLED.
	State   string        `yaml:"state"`
	Targets []EventTarget `yaml:"targets"`
}

// EventTarget is one target of a rule: exactly one of a queue, a topic, a
// state machine, a stream or a bus of the manifest, or any ARN.
type EventTarget struct {
	// ID defaults to the name of the queue, topic, state machine, stream or
	// bus; a target given by arn needs one.
	ID           string `yaml:"id"`
	Queue        string `yaml:"queue"`
	Topic        string `yaml:"topic"`
	StateMachine string `yaml:"stateMachine"`
	Stream       string `yaml:"stream"`
	Bus          string `yaml:"bus"`
	Arn          string `yaml:"arn"`

	// Input is a constant input, as YAML or as a JSON string.
	Input            JSONText               `yaml:"input"`
	InputPath        string                 `yaml:"inputPath"`
	InputTransformer *EventInputTransformer `yaml:"inputTransformer"`
	// MessageGroupID is the message group of a FIFO queue target.
	MessageGroupID string `yaml:"messageGroupId"`
	// PartitionKeyPath is the JSON path of a stream target's partition key.
	PartitionKeyPath string `yaml:"partitionKeyPath"`
	// DeadLetterQueue is a queue of the manifest that gets the events the
	// target could not take.
	DeadLetterQueue string `yaml:"deadLetterQueue"`
}

// EventInputTransformer is a target's input transformer.
type EventInputTransformer struct {
	InputPathsMap map[string]string `yaml:"inputPathsMap"`
	InputTemplate string            `yaml:"inputTemplate"`
}

// JSONText is JSON given in a manifest either as a string or as YAML, which
// is written as JSON.
type JSONText string

func (j *JSONText) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
		*j = JSONText(node.Value)
		return nil
	}
	var v any
	if err := node.Decode(&v); err != nil {
		return err
	}
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return err
	}
	*j = JSONText(strings.TrimSuffix(b.String(), "\n"))
	return nil
}

var validTargetID = regexp.MustCompile(`^[.\-_A-Za-z0-9]{1,64}$`)

// validate checks the buses, their rules and their targets, which must name
// resources the manifest declares.
func (e EventBridge) validate(m Manifest) error {
	declared := func(names []string) map[string]bool {
		set := map[string]bool{}
		for _, n := range names {
			set[n] = true
		}
		return set
	}
	var queues, topics, machines, streams, buses []string
	for _, q := range m.SQS.Queues {
		queues = append(queues, q.Name)
	}
	for _, t := range m.SNS.Topics {
		topics = append(topics, t.Name)
	}
	for _, sm := range m.StepFunctions.StateMachines {
		machines = append(machines, sm.Name)
	}
	for _, st := range m.Kinesis.Streams {
		streams = append(streams, st.Name)
	}
	for _, b := range e.Buses {
		buses = append(buses, b.Name)
	}
	refs := map[string]map[string]bool{
		"queue": declared(queues), "topic": declared(topics), "stateMachine": declared(machines),
		"stream": declared(streams), "bus": declared(append(buses, events.DefaultBus)),
	}
	seenBus := map[string]bool{}
	for i, b := range e.Buses {
		switch {
		case b.Name == "":
			return fmt.Errorf("eventBridge.buses[%d]: name is required", i)
		case seenBus[b.Name]:
			return fmt.Errorf("eventBridge.buses: %q is declared twice", b.Name)
		}
		seenBus[b.Name] = true
		seenRule := map[string]bool{}
		for j, r := range b.Rules {
			where := fmt.Sprintf("eventBridge.buses: %q: rule %q", b.Name, r.Name)
			switch {
			case r.Name == "":
				return fmt.Errorf("eventBridge.buses: %q: rules[%d]: name is required", b.Name, j)
			case seenRule[r.Name]:
				return fmt.Errorf("eventBridge.buses: %q: rule %q is declared twice", b.Name, r.Name)
			case r.EventPattern == "" && r.Schedule == "":
				return fmt.Errorf("%s needs an eventPattern, a schedule or both", where)
			case r.Schedule != "" && b.Name != events.DefaultBus:
				return fmt.Errorf("%s has a schedule; schedules are supported only on the default bus", where)
			case r.State != "" && r.State != "ENABLED" && r.State != "DISABLED":
				return fmt.Errorf("%s has state %q; it is ENABLED or DISABLED", where, r.State)
			}
			seenRule[r.Name] = true
			if r.EventPattern != "" {
				if err := events.ValidatePattern(string(r.EventPattern)); err != nil {
					return fmt.Errorf("%s: %w", where, apiMessage(err))
				}
			}
			if r.Schedule != "" {
				if err := events.ValidateSchedule(r.Schedule); err != nil {
					return fmt.Errorf("%s: schedule %q: %w", where, r.Schedule, apiMessage(err))
				}
			}
			for k, t := range r.Targets {
				if err := t.check(refs, refs["queue"]); err != nil {
					return fmt.Errorf("%s: targets[%d]: %w", where, k, err)
				}
			}
			targets, err := r.targets(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion})
			if err == nil {
				err = events.ValidateTargets(targets)
			}
			if err != nil {
				return fmt.Errorf("%s: %w", where, apiMessage(err))
			}
		}
	}
	return nil
}

// apiMessage is the message of an AWS error, without its code.
func apiMessage(err error) error {
	if e, ok := err.(*awsapi.Error); ok {
		return fmt.Errorf("%s", e.Message)
	}
	return err
}

// kind returns which resource a target names, and its name.
func (t EventTarget) kind() (string, string, int) {
	kind, name, n := "", "", 0
	for _, c := range []struct{ kind, name string }{
		{"queue", t.Queue}, {"topic", t.Topic}, {"stateMachine", t.StateMachine},
		{"stream", t.Stream}, {"bus", t.Bus}, {"arn", t.Arn},
	} {
		if c.name != "" {
			kind, name, n = c.kind, c.name, n+1
		}
	}
	return kind, name, n
}

func (t EventTarget) check(refs map[string]map[string]bool, queues map[string]bool) error {
	kind, name, n := t.kind()
	switch {
	case n != 1:
		return fmt.Errorf("give exactly one of queue, topic, stateMachine, stream, bus and arn")
	case kind == "arn" && t.ID == "":
		return fmt.Errorf("a target given by arn needs an id")
	case kind != "arn" && !refs[kind][name]:
		return fmt.Errorf("the %s %q is not declared", kind, name)
	case t.MessageGroupID != "" && kind != "queue":
		return fmt.Errorf("messageGroupId applies to a queue target only")
	case kind == "queue" && strings.HasSuffix(name, ".fifo") && t.MessageGroupID == "":
		return fmt.Errorf("the FIFO queue %q needs a messageGroupId", name)
	case t.PartitionKeyPath != "" && kind != "stream":
		return fmt.Errorf("partitionKeyPath applies to a stream target only")
	case t.DeadLetterQueue != "" && !queues[t.DeadLetterQueue]:
		return fmt.Errorf("the dead-letter queue %q is not declared", t.DeadLetterQueue)
	}
	if t.ID == "" && !validTargetID.MatchString(name) {
		return fmt.Errorf("%q is not a valid target id; give the target an id", name)
	}
	return nil
}

// targets are the rule's targets in the API's form.
func (r EventRule) targets(identity awsapi.Identity) ([]events.Target, error) {
	out := make([]events.Target, 0, len(r.Targets))
	for _, t := range r.Targets {
		kind, name, _ := t.kind()
		target := events.Target{ID: t.ID, Input: string(t.Input), InputPath: t.InputPath}
		if target.ID == "" {
			target.ID = name
		}
		switch kind {
		case "queue":
			target.Arn = identity.ARN("sqs", name)
		case "topic":
			target.Arn = identity.ARN("sns", name)
		case "stateMachine":
			target.Arn = identity.ARN("states", "stateMachine:"+name)
		case "stream":
			target.Arn = identity.ARN("kinesis", "stream/"+name)
		case "bus":
			target.Arn = identity.ARN("events", "event-bus/"+name)
		default:
			target.Arn = name
		}
		if t.InputTransformer != nil {
			target.InputTransformer = &events.InputTransformer{InputPathsMap: t.InputTransformer.InputPathsMap, InputTemplate: t.InputTransformer.InputTemplate}
		}
		if t.MessageGroupID != "" {
			target.SqsParameters = &events.SqsParameters{MessageGroupID: t.MessageGroupID}
		}
		if t.PartitionKeyPath != "" {
			target.KinesisParameters = &events.KinesisParameters{PartitionKeyPath: t.PartitionKeyPath}
		}
		if t.DeadLetterQueue != "" {
			target.DeadLetterConfig = &events.DeadLetterConfig{Arn: identity.ARN("sqs", t.DeadLetterQueue)}
		}
		out = append(out, target)
	}
	if _, err := json.Marshal(out); err != nil {
		return nil, err
	}
	return out, nil
}

// apply creates the buses and rules, or gives those that exist, as after a
// restore, the manifest's settings, and puts the rules' targets. Targets
// added through the API to a kept rule stay.
func (e EventBridge) apply(identity awsapi.Identity, bus *events.Service) error {
	for _, b := range e.Buses {
		if err := bus.EnsureBus(b.Name, b.Description); err != nil {
			return fmt.Errorf("eventBridge bus %q: %w", b.Name, err)
		}
		for _, r := range b.Rules {
			if _, err := bus.PutRule(events.RuleSpec{
				Name: r.Name, EventBusName: b.Name, EventPattern: string(r.EventPattern),
				ScheduleExpression: r.Schedule, State: r.State, Description: r.Description,
			}); err != nil {
				return fmt.Errorf("eventBridge bus %q: rule %q: %w", b.Name, r.Name, err)
			}
			if len(r.Targets) == 0 {
				continue
			}
			targets, err := r.targets(identity)
			if err == nil {
				_, err = bus.PutTargets(b.Name, r.Name, targets)
			}
			if err != nil {
				return fmt.Errorf("eventBridge bus %q: rule %q: %w", b.Name, r.Name, err)
			}
		}
	}
	return nil
}
