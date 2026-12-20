package sns

import (
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests. The URLs SNS hands to
// endpoints (ControlPath) are never checked: their token is the permission.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, p params) []awsapi.Access

func onAny(action string) authorization {
	return func(*Service, params) []awsapi.Access { return []awsapi.Access{awsapi.Allow(action, "*")} }
}

// onTopic is an operation that needs action on the topic the parameter
// names.
func onTopic(action, param string) authorization {
	return func(s *Service, p params) []awsapi.Access {
		return []awsapi.Access{s.topicAccess(action, p.get(param))}
	}
}

// onSubscription is an operation on a subscription: the action is needed
// on its topic, whose ARN starts the subscription's.
func onSubscription(action string) authorization {
	return func(s *Service, p params) []awsapi.Access {
		arn := p.get("SubscriptionArn")
		if i := strings.LastIndex(arn, ":"); i > 0 && strings.Count(arn, ":") == 6 {
			arn = arn[:i]
		}
		return []awsapi.Access{s.topicAccess(action, arn)}
	}
}

// authorizations names, for each operation, the IAM actions it needs and
// the topic they are needed on (Service Authorization Reference, Amazon
// SNS). Every operation has an entry: a test fails when one is missing.
var authorizations = map[string]authorization{
	"CreateTopic": func(s *Service, p params) []awsapi.Access {
		arn := s.identity.ARN("sns", p.get("Name"))
		tags := p.tags("Tags")
		out := []awsapi.Access{s.topicAccess("sns:CreateTopic", arn).RequestTags(tags)}
		if len(tags) > 0 {
			out = append(out, s.topicAccess("sns:TagResource", arn).RequestTags(tags))
		}
		return out
	},
	"DeleteTopic":        onTopic("sns:DeleteTopic", "TopicArn"),
	"ListTopics":         onAny("sns:ListTopics"),
	"GetTopicAttributes": onTopic("sns:GetTopicAttributes", "TopicArn"),
	"SetTopicAttributes": onTopic("sns:SetTopicAttributes", "TopicArn"),
	"Subscribe": func(s *Service, p params) []awsapi.Access {
		return []awsapi.Access{s.topicAccess("sns:Subscribe", p.get("TopicArn")).
			Key("sns:Protocol", p.get("Protocol")).Key("sns:Endpoint", p.get("Endpoint"))}
	},
	"ConfirmSubscription":       onTopic("sns:ConfirmSubscription", "TopicArn"),
	"Unsubscribe":               onSubscription("sns:Unsubscribe"),
	"ListSubscriptions":         onAny("sns:ListSubscriptions"),
	"ListSubscriptionsByTopic":  onTopic("sns:ListSubscriptionsByTopic", "TopicArn"),
	"GetSubscriptionAttributes": onSubscription("sns:GetSubscriptionAttributes"),
	"SetSubscriptionAttributes": onSubscription("sns:SetSubscriptionAttributes"),
	"Publish": func(s *Service, p params) []awsapi.Access {
		arn := p.get("TopicArn")
		if arn == "" {
			arn = p.get("TargetArn")
		}
		return []awsapi.Access{s.topicAccess("sns:Publish", arn)}
	},
	"PublishBatch": onTopic("sns:Publish", "TopicArn"),
	"TagResource": func(s *Service, p params) []awsapi.Access {
		return []awsapi.Access{s.topicAccess("sns:TagResource", p.get("ResourceArn")).RequestTags(p.tags("Tags"))}
	},
	"UntagResource": func(s *Service, p params) []awsapi.Access {
		return []awsapi.Access{s.topicAccess("sns:UntagResource", p.get("ResourceArn")).Key("aws:TagKeys", p.list("TagKeys")...)}
	},
	"ListTagsForResource": onTopic("sns:ListTagsForResource", "ResourceArn"),
}

// topicAccess is action on the topic with the ARN, with the topic's policy
// and tags. A topic whose Policy attribute was never set has the default
// policy, which grants nothing to a caller by itself.
func (s *Service) topicAccess(action, arn string) awsapi.Access {
	a := awsapi.Allow(action, arn)
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, err := s.topicByARNLocked(arn); err == nil {
		a = a.With(s.policyLocked(t)).ResourceTags(t.tags)
	}
	return a
}

// policyLocked is the topic's policy: the one set, else the default one.
func (s *Service) policyLocked(t *topic) string {
	if p := t.attrs["Policy"]; p != "" {
		return p
	}
	return s.defaultPolicy(t.arn)
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, p params) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAuthorization("stratus has no authorization mapping for the SNS operation " + operation + ".")
	}
	if d := s.authz.Authorize(r, fn(s, p)...); d != nil {
		return errAuthorization(d.Message)
	}
	return nil
}
