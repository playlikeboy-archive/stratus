package sfn

import (
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its state machine,
// execution or activity.
type authInput struct {
	Name                   string
	StateMachineArn        string
	ExecutionArn           string
	ActivityArn            string
	ResourceArn            string
	RoleArn                string
	StateMachineAliasArn   string
	StateMachineVersionArn string
	Publish                bool
	RoutingConfiguration   []struct{ StateMachineVersionArn string }
	Tags                   []struct{ Key, Value string }
	TagKeys                []string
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

// on is an operation that needs action on the resource pick returns.
func on(action string, pick func(*authInput) string) authorization {
	return func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow(action, pick(in))}
	}
}

func ofMachine(in *authInput) string   { return in.StateMachineArn }
func ofExecution(in *authInput) string { return in.ExecutionArn }
func ofActivity(in *authInput) string  { return in.ActivityArn }
func ofAlias(in *authInput) string     { return in.StateMachineAliasArn }
func ofNothing(*authInput) string      { return "*" }

// passRole is the permission to hand a role to Step Functions.
func passRole(role string) awsapi.Access {
	return awsapi.Allow("iam:PassRole", role).Key("iam:PassedToService", "states.amazonaws.com")
}

// authorizations names, for each operation, the IAM actions it needs and
// the resource they are needed on (Service Authorization Reference, AWS
// Step Functions). Every operation has an entry: a test fails when one is
// missing.
var authorizations = map[string]authorization{
	"CreateStateMachine": func(s *Service, in *authInput) []awsapi.Access {
		arn := s.identity.ARN("states", "stateMachine:"+in.Name)
		out := []awsapi.Access{awsapi.Allow("states:CreateStateMachine", arn).RequestTags(in.tags())}
		if in.RoleArn != "" {
			out = append(out, passRole(in.RoleArn))
		}
		if len(in.Tags) > 0 {
			out = append(out, awsapi.Allow("states:TagResource", arn).RequestTags(in.tags()))
		}
		if in.Publish {
			out = append(out, awsapi.Allow("states:PublishStateMachineVersion", arn))
		}
		return out
	},
	"UpdateStateMachine": func(_ *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{awsapi.Allow("states:UpdateStateMachine", in.StateMachineArn)}
		if in.RoleArn != "" {
			out = append(out, passRole(in.RoleArn))
		}
		if in.Publish {
			out = append(out, awsapi.Allow("states:PublishStateMachineVersion", in.StateMachineArn))
		}
		return out
	},
	"DescribeStateMachine": on("states:DescribeStateMachine", ofMachine),
	"ListStateMachines":    on("states:ListStateMachines", ofNothing),
	"DeleteStateMachine":   on("states:DeleteStateMachine", ofMachine),
	"StartExecution":       on("states:StartExecution", ofMachine),
	"StartSyncExecution":   on("states:StartSyncExecution", ofMachine),
	"StopExecution":        on("states:StopExecution", ofExecution),
	"DescribeExecution":    on("states:DescribeExecution", ofExecution),
	"ListExecutions":       on("states:ListExecutions", ofMachine),
	"GetExecutionHistory":  on("states:GetExecutionHistory", ofExecution),
	// A task token names no resource.
	"SendTaskSuccess":   on("states:SendTaskSuccess", ofNothing),
	"SendTaskFailure":   on("states:SendTaskFailure", ofNothing),
	"SendTaskHeartbeat": on("states:SendTaskHeartbeat", ofNothing),
	"CreateActivity": func(s *Service, in *authInput) []awsapi.Access {
		arn := s.identity.ARN("states", "activity:"+in.Name)
		out := []awsapi.Access{awsapi.Allow("states:CreateActivity", arn).RequestTags(in.tags())}
		if len(in.Tags) > 0 {
			out = append(out, awsapi.Allow("states:TagResource", arn).RequestTags(in.tags()))
		}
		return out
	},
	"DeleteActivity":   on("states:DeleteActivity", ofActivity),
	"DescribeActivity": on("states:DescribeActivity", ofActivity),
	"ListActivities":   on("states:ListActivities", ofNothing),
	"GetActivityTask":  on("states:GetActivityTask", ofActivity),
	"TagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("states:TagResource", in.ResourceArn).RequestTags(in.tags())}
	},
	"UntagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("states:UntagResource", in.ResourceArn).Key("aws:TagKeys", in.TagKeys...)}
	},
	"ListTagsForResource": on("states:ListTagsForResource", func(in *authInput) string { return in.ResourceArn }),

	"ValidateStateMachineDefinition": on("states:ValidateStateMachineDefinition", ofNothing),
	"PublishStateMachineVersion":     on("states:PublishStateMachineVersion", ofMachine),
	"ListStateMachineVersions":       on("states:ListStateMachineVersions", ofMachine),
	"DeleteStateMachineVersion": on("states:DeleteStateMachineVersion",
		func(in *authInput) string { return in.StateMachineVersionArn }),
	// An alias is named after the state machine its versions are of.
	"CreateStateMachineAlias": func(_ *Service, in *authInput) []awsapi.Access {
		arn := "*"
		if len(in.RoutingConfiguration) > 0 {
			version := in.RoutingConfiguration[0].StateMachineVersionArn
			if i := strings.LastIndex(version, ":"); i > 0 {
				arn = version[:i] + ":" + in.Name
			}
		}
		return []awsapi.Access{awsapi.Allow("states:CreateStateMachineAlias", arn)}
	},
	"DescribeStateMachineAlias": on("states:DescribeStateMachineAlias", ofAlias),
	"UpdateStateMachineAlias":   on("states:UpdateStateMachineAlias", ofAlias),
	"DeleteStateMachineAlias":   on("states:DeleteStateMachineAlias", ofAlias),
	"ListStateMachineAliases":   on("states:ListStateMachineAliases", ofMachine),
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the Step Functions operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is Step Functions' answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error { return apiError("AccessDeniedException", message) }
