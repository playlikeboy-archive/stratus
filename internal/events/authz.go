package events

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its bus and rule.
type authInput struct {
	Name         string
	Rule         string
	EventBusName string
	ResourceARN  string
	RoleArn      string
	Targets      []struct{ RoleArn string }
	Entries      []struct {
		EventBusName string
		Source       string
		DetailType   string
	}
	Tags    []struct{ Key, Value string }
	TagKeys []string
}

func (in *authInput) tags() map[string]string {
	if len(in.Tags) == 0 {
		return nil
	}
	m := make(map[string]string, len(in.Tags))
	for _, t := range in.Tags {
		m[t.Key] = t.Value
	}
	return m
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, in *authInput) []awsapi.Access

func onAny(action string) authorization {
	return func(*Service, *authInput) []awsapi.Access { return []awsapi.Access{awsapi.Allow(action, "*")} }
}

// onBus is an operation that needs action on the bus of Name.
func onBus(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.busAccess(action, in.Name)}
	}
}

// onRule is an operation that needs action on the rule of Name, or of
// Rule, of the bus of EventBusName.
func onRule(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.ruleAccess(action, in)}
	}
}

// passRole is the permission to hand a role to EventBridge.
func passRole(role string) awsapi.Access {
	return awsapi.Allow("iam:PassRole", role).Key("iam:PassedToService", "events.amazonaws.com")
}

// authorizations names, for each operation, the IAM actions it needs and
// the bus or rule they are needed on (Service Authorization Reference,
// Amazon EventBridge). Every operation has an entry: a test fails when one
// is missing.
var authorizations = map[string]authorization{
	"CreateEventBus": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.busAccess("events:CreateEventBus", in.Name).RequestTags(in.tags())}
	},
	"UpdateEventBus":   onBus("events:UpdateEventBus"),
	"DeleteEventBus":   onBus("events:DeleteEventBus"),
	"DescribeEventBus": onBus("events:DescribeEventBus"),
	"ListEventBuses":   onAny("events:ListEventBuses"),
	// The reference gives the two no resource type.
	"PutPermission":    onAny("events:PutPermission"),
	"RemovePermission": onAny("events:RemovePermission"),
	"PutRule": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.ruleAccess("events:PutRule", in).RequestTags(in.tags())}
		if in.RoleArn != "" {
			out = append(out, passRole(in.RoleArn))
		}
		return out
	},
	"DescribeRule":          onRule("events:DescribeRule"),
	"DeleteRule":            onRule("events:DeleteRule"),
	"ListRules":             onAny("events:ListRules"),
	"EnableRule":            onRule("events:EnableRule"),
	"DisableRule":           onRule("events:DisableRule"),
	"ListRuleNamesByTarget": onAny("events:ListRuleNamesByTarget"),
	"PutTargets": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.ruleAccess("events:PutTargets", in)}
		seen := map[string]bool{}
		for _, t := range in.Targets {
			if t.RoleArn != "" && !seen[t.RoleArn] {
				seen[t.RoleArn] = true
				out = append(out, passRole(t.RoleArn))
			}
		}
		return out
	},
	"RemoveTargets":     onRule("events:RemoveTargets"),
	"ListTargetsByRule": onRule("events:ListTargetsByRule"),
	"TagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("events:TagResource", in.ResourceARN).RequestTags(in.tags())}
	},
	"UntagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("events:UntagResource", in.ResourceARN).Key("aws:TagKeys", in.TagKeys...)}
	},
	"ListTagsForResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("events:ListTagsForResource", in.ResourceARN)}
	},
	"TestEventPattern": onAny("events:TestEventPattern"),
	// PutEvents needs the permission on the bus of every entry; the
	// bus's policy may grant it, which is how another account puts events.
	"PutEvents": func(s *Service, in *authInput) []awsapi.Access {
		out := make([]awsapi.Access, 0, len(in.Entries))
		for _, e := range in.Entries {
			out = append(out, s.busAccess("events:PutEvents", e.EventBusName).
				Key("events:source", e.Source).Key("events:detail-type", e.DetailType))
		}
		if len(out) == 0 {
			out = append(out, s.busAccess("events:PutEvents", ""))
		}
		return out
	},
}

// busAccess is action on the bus ref names, by name or ARN (none is the
// default bus), with the bus's policy and tags.
func (s *Service) busAccess(action, ref string) awsapi.Access {
	name, err := s.busNameOf(ref)
	if err != nil {
		return awsapi.Allow(action, ref)
	}
	a := awsapi.Allow(action, s.identity.ARN("events", "event-bus/"+name))
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.buses[name]; ok {
		a = a.With(b.policy.text()).ResourceTags(b.tags)
	}
	return a
}

func (s *Service) ruleAccess(action string, in *authInput) awsapi.Access {
	rule := in.Name
	if rule == "" {
		rule = in.Rule
	}
	bus, err := s.busNameOf(in.EventBusName)
	if err != nil {
		bus = in.EventBusName
	}
	return awsapi.Allow(action, s.RuleARN(bus, rule))
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the EventBridge operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is EventBridge's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error {
	return apiError(http.StatusBadRequest, "AccessDeniedException", message)
}
