package scheduler

import (
	"net/http"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// routes names the operation of each collection and method; "/name" marks
// the paths that name a resource in the collection.
var routes = map[string]string{
	"GET schedules":               "ListSchedules",
	"POST schedules/name":         "CreateSchedule",
	"PUT schedules/name":          "UpdateSchedule",
	"GET schedules/name":          "GetSchedule",
	"DELETE schedules/name":       "DeleteSchedule",
	"GET schedule-groups":         "ListScheduleGroups",
	"POST schedule-groups/name":   "CreateScheduleGroup",
	"GET schedule-groups/name":    "GetScheduleGroup",
	"DELETE schedule-groups/name": "DeleteScheduleGroup",
	"POST tags/name":              "TagResource",
	"DELETE tags/name":            "UntagResource",
	"GET tags/name":               "ListTagsForResource",
}

// operationOf is the operation of a request; "" when there is none.
func operationOf(collection, name, method string) string {
	key := method + " " + collection
	if name != "" {
		key += "/name"
	}
	return routes[key]
}

// authInput is what a request of an operation names: the resource in its
// path and, in its body or its query, the group, the role and the tags.
type authInput struct {
	name      string
	query     map[string][]string
	GroupName string
	Target    struct{ RoleArn string }
	Tags      []struct{ Key, Value string }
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

// onSchedule is an operation on the schedule of the path, in the group the
// body or the query names.
func onSchedule(action string, passRole bool) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		group := in.GroupName
		if group == "" && len(in.query["groupName"]) > 0 {
			group = in.query["groupName"][0]
		}
		out := []awsapi.Access{awsapi.Allow(action, s.scheduleARN(groupOf(group), in.name))}
		if passRole && in.Target.RoleArn != "" {
			out = append(out, awsapi.Allow("iam:PassRole", in.Target.RoleArn).
				Key("iam:PassedToService", "scheduler.amazonaws.com"))
		}
		return out
	}
}

// onGroup is an operation on the schedule group of the path.
func onGroup(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow(action, s.identity.ARN("scheduler", "schedule-group/"+in.name))}
	}
}

// authorizations names, for each operation, the IAM actions it needs and
// the schedule or group they are needed on (Service Authorization
// Reference, Amazon EventBridge Scheduler). Every operation of routes has
// an entry: a test fails when one is missing.
var authorizations = map[string]authorization{
	"ListSchedules":      onAny("scheduler:ListSchedules"),
	"CreateSchedule":     onSchedule("scheduler:CreateSchedule", true),
	"UpdateSchedule":     onSchedule("scheduler:UpdateSchedule", true),
	"GetSchedule":        onSchedule("scheduler:GetSchedule", false),
	"DeleteSchedule":     onSchedule("scheduler:DeleteSchedule", false),
	"ListScheduleGroups": onAny("scheduler:ListScheduleGroups"),
	"CreateScheduleGroup": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{onGroup("scheduler:CreateScheduleGroup")(s, in)[0].RequestTags(in.tags())}
		if len(in.Tags) > 0 {
			out = append(out, onGroup("scheduler:TagResource")(s, in)[0].RequestTags(in.tags()))
		}
		return out
	},
	"GetScheduleGroup": onGroup("scheduler:GetScheduleGroup"),
	// Deleting a group deletes its schedules.
	"DeleteScheduleGroup": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{onGroup("scheduler:DeleteScheduleGroup")(s, in)[0],
			awsapi.Allow("scheduler:DeleteSchedule", s.scheduleARN(in.name, "*"))}
	},
	// The tagged resource is named by its ARN, in the path.
	"TagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("scheduler:TagResource", in.name).RequestTags(in.tags())}
	},
	"UntagResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("scheduler:UntagResource", in.name).Key("aws:TagKeys", in.query["TagKeys"]...)}
	},
	"ListTagsForResource": func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("scheduler:ListTagsForResource", in.name)}
	},
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation, name string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the EventBridge Scheduler operation " + operation + ".")
	}
	in := authInput{name: name, query: r.URL.Query()}
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is EventBridge Scheduler's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusForbidden, Code: "AccessDeniedException", Message: message}
}
