package sqs

import (
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its queues.
type authInput struct {
	QueueUrl       string //nolint:revive // the wire name
	QueueName      string
	SourceArn      string
	DestinationArn string
	TaskHandle     string
	Tags           map[string]string
	TagKeys        []string
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, in *authInput) []awsapi.Access

// onQueue is an operation that needs actions on the queue of QueueUrl.
func onQueue(actions ...string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return s.queueAccesses(queueName(in.QueueUrl), actions...)
	}
}

// authorizations names, for each operation, the IAM actions it needs and
// the queue they are needed on (Service Authorization Reference, Amazon
// SQS). A batch operation needs the action of the single one. Every
// operation has an entry: a test fails when one is missing.
var authorizations = map[string]authorization{
	"CreateQueue": func(s *Service, in *authInput) []awsapi.Access {
		out := s.queueAccesses(in.QueueName, "sqs:CreateQueue")
		out[0] = out[0].RequestTags(in.Tags)
		if len(in.Tags) > 0 {
			out = append(out, s.queueAccesses(in.QueueName, "sqs:TagQueue")[0].RequestTags(in.Tags))
		}
		return out
	},
	"GetQueueUrl": func(s *Service, in *authInput) []awsapi.Access {
		return s.queueAccesses(in.QueueName, "sqs:GetQueueUrl")
	},
	"ListQueues": func(*Service, *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("sqs:ListQueues", "*")}
	},
	"DeleteQueue":                  onQueue("sqs:DeleteQueue"),
	"GetQueueAttributes":           onQueue("sqs:GetQueueAttributes"),
	"SetQueueAttributes":           onQueue("sqs:SetQueueAttributes"),
	"PurgeQueue":                   onQueue("sqs:PurgeQueue"),
	"SendMessage":                  onQueue("sqs:SendMessage"),
	"SendMessageBatch":             onQueue("sqs:SendMessage"),
	"ReceiveMessage":               onQueue("sqs:ReceiveMessage"),
	"DeleteMessage":                onQueue("sqs:DeleteMessage"),
	"DeleteMessageBatch":           onQueue("sqs:DeleteMessage"),
	"ChangeMessageVisibility":      onQueue("sqs:ChangeMessageVisibility"),
	"ChangeMessageVisibilityBatch": onQueue("sqs:ChangeMessageVisibility"),
	"ListDeadLetterSourceQueues":   onQueue("sqs:ListDeadLetterSourceQueues"),
	"ListQueueTags":                onQueue("sqs:ListQueueTags"),
	"AddPermission":                onQueue("sqs:AddPermission"),
	"RemovePermission":             onQueue("sqs:RemovePermission"),
	"TagQueue": func(s *Service, in *authInput) []awsapi.Access {
		out := s.queueAccesses(queueName(in.QueueUrl), "sqs:TagQueue")
		out[0] = out[0].RequestTags(in.Tags)
		return out
	},
	"UntagQueue": func(s *Service, in *authInput) []awsapi.Access {
		out := s.queueAccesses(queueName(in.QueueUrl), "sqs:UntagQueue")
		out[0] = out[0].Key("aws:TagKeys", in.TagKeys...)
		return out
	},
	// A move task reads the source queue and writes the destination one;
	// without a destination the messages go back to the queues they came
	// from, which the reference does not ask a permission for.
	"StartMessageMoveTask": func(s *Service, in *authInput) []awsapi.Access {
		out := s.queueAccesses(arnQueue(in.SourceArn), "sqs:StartMessageMoveTask", "sqs:ReceiveMessage",
			"sqs:DeleteMessage", "sqs:GetQueueAttributes")
		if in.DestinationArn != "" {
			out = append(out, s.queueAccesses(arnQueue(in.DestinationArn), "sqs:SendMessage")...)
		}
		return out
	},
	"ListMessageMoveTasks": func(s *Service, in *authInput) []awsapi.Access {
		return s.queueAccesses(arnQueue(in.SourceArn), "sqs:ListMessageMoveTasks", "sqs:GetQueueAttributes")
	},
	"CancelMessageMoveTask": func(s *Service, in *authInput) []awsapi.Access {
		return s.queueAccesses(s.moveTaskSource(in.TaskHandle), "sqs:CancelMessageMoveTask", "sqs:ReceiveMessage",
			"sqs:DeleteMessage", "sqs:GetQueueAttributes")
	},
}

// arnQueue is the queue's name of an ARN.
func arnQueue(arn string) string { return arn[strings.LastIndex(arn, ":")+1:] }

// moveTaskSource is the source queue of the move task with the handle; ""
// when there is none.
func (s *Service) moveTaskSource(handle string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, q := range s.queues {
		for _, t := range q.moveTasks {
			if t.taskHandle == handle {
				return name
			}
		}
	}
	return ""
}

// queueAccesses are the actions on the queue with the name, each with the
// queue's policy and tags. A queue that does not exist has neither; a
// request that names none is for every queue.
func (s *Service) queueAccesses(name string, actions ...string) []awsapi.Access {
	resource := "*"
	policy := ""
	var tags map[string]string
	if name != "" {
		resource = s.arn(name)
		s.mu.Lock()
		if q, ok := s.queues[name]; ok {
			policy = q.cfg.stored["Policy"]
			tags = make(map[string]string, len(q.tags))
			for k, v := range q.tags {
				tags[k] = v
			}
		}
		s.mu.Unlock()
	}
	out := make([]awsapi.Access, len(actions))
	for i, action := range actions {
		out[i] = awsapi.Allow(action, resource).With(policy).ResourceTags(tags)
	}
	return out
}

// authorize asks the authorizer whether the caller may run the operation.
// query tells the protocol, which decides the shape of the error.
func (s *Service) authorize(r *http.Request, operation string, body []byte, query bool) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the SQS operation "+operation+".", query)
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message, query)
	}
	return nil
}

// errAccessDenied is SQS's answer to a request IAM denies: over the JSON
// protocol an AccessDeniedException that names the query protocol's code,
// which is what an SDK reports; over the query protocol AccessDenied.
func errAccessDenied(message string, query bool) *awsapi.Error {
	status := http.StatusBadRequest
	if query {
		status = http.StatusForbidden
	}
	return &awsapi.Error{Status: status, Code: "AccessDeniedException", QueryCode: "AccessDenied", Message: message}
}
