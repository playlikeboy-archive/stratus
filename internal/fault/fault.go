// Package fault injects failures into the emulator's API: rules that make
// the calls they match fail with a throttling error, an internal error or
// any error they spell out, or answer late, so that an application's
// handling of the failures a load cannot provoke can be tested.
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The kinds of a rule, as a rule names them.
const (
	Throttling    = string(awsapi.FaultThrottling)
	InternalError = string(awsapi.FaultInternalError)
	Unavailable   = string(awsapi.FaultUnavailable)
	Error         = string(awsapi.FaultError)
)

// AnyService is the service of a rule that matches the calls of every
// service.
const AnyService = "*"

// Duration is a time.Duration that JSON writes as text: "250ms", "2s".
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return errors.New(`delay must be a duration in text, such as "250ms"`)
	}
	parsed, err := ParseDelay(text)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// ParseDelay reads a rule's delay: a duration such as "250ms" or "2s".
func ParseDelay(text string) (time.Duration, error) {
	if text == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(text)
	if err != nil {
		return 0, fmt.Errorf(`delay %q is not a duration such as "250ms"`, text)
	}
	return d, nil
}

// Rule makes the API calls it matches fail, answer late, or both.
type Rule struct {
	// ID names the rule; the emulator gives it when the rule is added.
	ID string `json:"id"`

	// Service is the service whose calls the rule matches, by its name in
	// a credential scope: "dynamodb", "sqs", "s3"... AnyService matches
	// every service.
	Service string `json:"service"`
	// Operation is the API operation, "PutItem"; empty matches every one.
	Operation string `json:"operation,omitempty"`
	// Resource is a resource the call names: its ARN, a pattern of it with
	// "*", or its name. Empty matches every call.
	Resource string `json:"resource,omitempty"`
	// Account is the account the call acts in; empty matches every one.
	Account string `json:"account,omitempty"`

	// Kind is the failure: Throttling, InternalError or Unavailable, each
	// answered with the service's own error for it, or Error, which Code
	// spells out. Empty with a Code is Error; empty without one fails
	// nothing, and the rule only delays.
	Kind string `json:"kind,omitempty"`
	// Code, Status and Message are the error's code, HTTP status and
	// message, in place of those of the kind.
	Code    string `json:"code,omitempty"`
	Status  int    `json:"status,omitempty"`
	Message string `json:"message,omitempty"`

	// Count is how many more calls the rule applies to, after which it is
	// gone; 0 is every call until the rule is removed.
	Count int `json:"count,omitempty"`
	// Probability is the chance, above 0 and up to 1, that the rule
	// applies to a call it matches; 0 is always.
	Probability float64 `json:"probability,omitempty"`
	// Delay is how long a call the rule applies to waits before it is
	// answered.
	Delay Duration `json:"delay,omitempty"`

	// Hits is how many calls the rule has applied to.
	Hits int `json:"hits"`
}

// services are the services a rule can name, by their name in a credential
// scope.
var services = []string{"sqs", "kinesis", "s3", "dynamodb", "dynamodbstreams", "states", "secretsmanager", "ssm", "sns",
	"events", "scheduler", "lambda", "iam", "sts"}

// aliases are other names people know the services by.
var aliases = map[string]string{
	"stepfunctions":    "states",
	"sfn":              "states",
	"eventbridge":      "events",
	"secretsManager":   "secretsmanager",
	"secrets-manager":  "secretsmanager",
	"dynamodb-streams": "dynamodbstreams",
	"streams.dynamodb": "dynamodbstreams",
}

// Services lists the services a rule can name.
func Services() []string { return slices.Clone(services) }

// Normalize checks a rule as it was written and returns it as the injector
// keeps it: the service by its canonical name, the kind filled in.
func Normalize(r Rule) (Rule, error) {
	r.ID, r.Hits = "", 0
	name := strings.TrimSpace(r.Service)
	if canonical, ok := aliases[name]; ok {
		name = canonical
	} else if canonical, ok := aliases[strings.ToLower(name)]; ok {
		name = canonical
	} else {
		name = strings.ToLower(name)
	}
	switch {
	case name == "":
		return r, errors.New(`service is required: a service such as "dynamodb", or "*" for every service`)
	case name != AnyService && !slices.Contains(services, name):
		return r, fmt.Errorf("unknown service %q: use one of %s, or \"*\"", r.Service, strings.Join(services, ", "))
	}
	r.Service = name
	if r.Kind == "" && r.Code != "" {
		r.Kind = Error
	}
	switch r.Kind {
	case Throttling, InternalError, Unavailable:
	case Error:
		if r.Code == "" {
			return r, errors.New(`a fault of kind "error" needs a code`)
		}
	case "":
		if r.Delay <= 0 {
			return r, errors.New("a fault needs a kind, a code or a delay")
		}
		if r.Status != 0 || r.Message != "" {
			return r, errors.New("status and message need a kind or a code")
		}
	default:
		return r, fmt.Errorf("unknown kind %q: use %s, %s, %s or %s", r.Kind, Throttling, InternalError, Unavailable, Error)
	}
	switch {
	case r.Status != 0 && (r.Status < 400 || r.Status > 599):
		return r, fmt.Errorf("status %d is not the status of an error: it must be between 400 and 599", r.Status)
	case r.Count < 0:
		return r, errors.New("count must not be negative")
	case r.Probability < 0 || r.Probability > 1:
		return r, errors.New("probability must be between 0 and 1")
	case r.Delay < 0:
		return r, errors.New("delay must not be negative")
	case r.Account != "" && !awsapi.IsAccountID(r.Account):
		return r, fmt.Errorf("account %q is not an account id: it must be 12 digits", r.Account)
	}
	return r, nil
}

// Injector holds the rules of one emulator and applies them to its calls:
// it is the awsapi.FaultInjector of every service. Without rules it costs a
// call one atomic read.
type Injector struct {
	// active is how many rules there are, read without the lock.
	active atomic.Int32

	mu    sync.Mutex
	rules []*Rule
	next  int
	// chance draws a number in [0, 1); a test replaces it.
	chance func() float64
	// sleep waits d, or until the request is gone; a test replaces it.
	sleep func(r *http.Request, d time.Duration)
}

// NewInjector returns an injector without rules.
func NewInjector() *Injector {
	return &Injector{chance: rand.Float64, sleep: sleep}
}

func sleep(r *http.Request, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-r.Context().Done():
	}
}

// Add checks a rule and adds it, after the rules there are: of the rules
// that match a call, the oldest applies. It returns the rule as it is
// kept, with its ID.
func (i *Injector) Add(r Rule) (Rule, error) {
	r, err := Normalize(r)
	if err != nil {
		return Rule{}, err
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.next++
	r.ID = "fault-" + strconv.Itoa(i.next)
	i.rules = append(i.rules, &r)
	i.active.Store(int32(len(i.rules)))
	return r, nil
}

// Rules lists the rules, oldest first. A rule whose count is used up is
// gone.
func (i *Injector) Rules() []Rule {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := make([]Rule, len(i.rules))
	for n, r := range i.rules {
		out[n] = *r
	}
	return out
}

// Remove drops the rule with the id and reports whether there was one.
func (i *Injector) Remove(id string) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	for n, r := range i.rules {
		if r.ID == id {
			i.rules = slices.Delete(i.rules, n, n+1)
			i.active.Store(int32(len(i.rules)))
			return true
		}
	}
	return false
}

// Clear drops every rule.
func (i *Injector) Clear() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.rules = nil
	i.active.Store(0)
}

// Inject applies the oldest rule that matches the call. A call the emulator
// makes itself, as the web panel does, or one service on another's behalf,
// is never failed.
func (i *Injector) Inject(r *http.Request, service, operation string, resources func() []string) *awsapi.Fault {
	if i.active.Load() == 0 {
		return nil
	}
	caller, _ := awsapi.CallerOf(r.Context())
	if caller.Internal {
		return nil
	}
	i.mu.Lock()
	var candidates []*Rule
	for _, rule := range i.rules {
		if (rule.Service == AnyService || rule.Service == service) &&
			(rule.Operation == "" || strings.EqualFold(rule.Operation, operation)) &&
			(rule.Account == "" || rule.Account == caller.Account) {
			candidates = append(candidates, rule)
		}
	}
	i.mu.Unlock()

	// The resources are worked out without the lock, and only when a rule
	// asks: a service may take locks of its own to name them.
	var named []string
	resolved := false
	for _, rule := range candidates {
		if rule.Resource != "" {
			if !resolved {
				named, resolved = resources(), true
			}
			if !slices.ContainsFunc(named, func(arn string) bool { return awsapi.ResourceMatches(rule.Resource, arn) }) {
				continue
			}
		}
		applied, ok := i.apply(rule)
		if !ok {
			continue
		}
		if applied.Delay > 0 {
			i.sleep(r, time.Duration(applied.Delay))
		}
		if applied.Kind == "" {
			return nil
		}
		return &awsapi.Fault{Kind: awsapi.FaultKind(applied.Kind), Code: applied.Code, Status: applied.Status, Message: applied.Message}
	}
	return nil
}

// apply counts one call against the rule, unless the rule is gone or its
// chance says no, and returns the rule as it applies.
func (i *Injector) apply(rule *Rule) (Rule, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	n := slices.Index(i.rules, rule)
	if n < 0 {
		return Rule{}, false
	}
	if rule.Probability > 0 && rule.Probability < 1 && i.chance() >= rule.Probability {
		return Rule{}, false
	}
	rule.Hits++
	if rule.Count > 0 {
		if rule.Count--; rule.Count == 0 {
			i.rules = slices.Delete(i.rules, n, n+1)
			i.active.Store(int32(len(i.rules)))
		}
	}
	return *rule, true
}
