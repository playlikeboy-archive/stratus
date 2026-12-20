package kinesis

import (
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation asks a first. It
// must be called before the service serves requests.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// authInput holds the members by which a request names its stream or
// consumer.
type authInput struct {
	StreamName    string
	StreamARN     string
	ConsumerName  string
	ConsumerARN   string
	ResourceARN   string
	ShardIterator string
	Tags          map[string]string
	TagKeys       []string
}

// authorization says what IAM authorizes for a request of one operation.
type authorization func(s *Service, in *authInput) []awsapi.Access

// onStream is an operation that needs action on the stream it names.
func onStream(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.streamAccess(action, in.streamName(s))}
	}
}

// onAny is an operation whose action has no resource.
func onAny(action string) authorization {
	return func(*Service, *authInput) []awsapi.Access { return []awsapi.Access{awsapi.Allow(action, "*")} }
}

// onConsumer is an operation that needs action on the consumer it names.
func onConsumer(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.consumerAccess(action, in)}
	}
}

// onResource is an operation on the stream or consumer of ResourceARN.
func onResource(action string) authorization {
	return func(s *Service, in *authInput) []awsapi.Access {
		if strings.Contains(in.ResourceARN, "/consumer/") {
			return []awsapi.Access{s.consumerAccess(action, &authInput{ConsumerARN: in.ResourceARN})}
		}
		return []awsapi.Access{s.streamAccess(action, (&authInput{StreamARN: in.ResourceARN}).streamName(s))}
	}
}

// authorizations names, for each operation, the IAM action it needs and
// the stream or consumer it is needed on (Service Authorization Reference,
// Amazon Kinesis Data Streams). Every operation has an entry: a test fails
// when one is missing.
var authorizations = map[string]authorization{
	"CreateStream": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.streamAccess("kinesis:CreateStream", in.StreamName).RequestTags(in.Tags)}
		if len(in.Tags) > 0 {
			out = append(out, s.streamAccess("kinesis:AddTagsToStream", in.StreamName).RequestTags(in.Tags))
		}
		return out
	},
	"DeleteStream":                  onStream("kinesis:DeleteStream"),
	"DescribeStream":                onStream("kinesis:DescribeStream"),
	"DescribeStreamSummary":         onStream("kinesis:DescribeStreamSummary"),
	"ListStreams":                   onAny("kinesis:ListStreams"),
	"ListShards":                    onStream("kinesis:ListShards"),
	"PutRecord":                     onStream("kinesis:PutRecord"),
	"PutRecords":                    onStream("kinesis:PutRecords"),
	"GetShardIterator":              onStream("kinesis:GetShardIterator"),
	"IncreaseStreamRetentionPeriod": onStream("kinesis:IncreaseStreamRetentionPeriod"),
	"DecreaseStreamRetentionPeriod": onStream("kinesis:DecreaseStreamRetentionPeriod"),
	"StartStreamEncryption":         onStream("kinesis:StartStreamEncryption"),
	"StopStreamEncryption":          onStream("kinesis:StopStreamEncryption"),
	"ListTagsForStream":             onStream("kinesis:ListTagsForStream"),
	"SplitShard":                    onStream("kinesis:SplitShard"),
	"MergeShards":                   onStream("kinesis:MergeShards"),
	"ListStreamConsumers":           onStream("kinesis:ListStreamConsumers"),
	// The reference gives these actions no resource type.
	"UpdateShardCount":          onAny("kinesis:UpdateShardCount"),
	"UpdateStreamMode":          onAny("kinesis:UpdateStreamMode"),
	"DescribeLimits":            onAny("kinesis:DescribeLimits"),
	"EnableEnhancedMonitoring":  onAny("kinesis:EnableEnhancedMonitoring"),
	"DisableEnhancedMonitoring": onAny("kinesis:DisableEnhancedMonitoring"),
	"AddTagsToStream": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.streamAccess("kinesis:AddTagsToStream", in.streamName(s)).RequestTags(in.Tags)}
	},
	"RemoveTagsFromStream": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.streamAccess("kinesis:RemoveTagsFromStream", in.streamName(s)).Key("aws:TagKeys", in.TagKeys...)}
	},
	// The stream of an iterator is the one it was issued for.
	"GetRecords": func(s *Service, in *authInput) []awsapi.Access {
		name := in.streamName(s)
		if it, err := decodeIterator(in.ShardIterator); err == nil {
			name = it.stream
		}
		return []awsapi.Access{s.streamAccess("kinesis:GetRecords", name)}
	},
	"RegisterStreamConsumer": func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.streamAccess("kinesis:RegisterStreamConsumer", in.streamName(s)).RequestTags(in.Tags)}
		if len(in.Tags) > 0 {
			out = append(out, s.streamAccess("kinesis:TagResource", in.streamName(s)).RequestTags(in.Tags))
		}
		return out
	},
	"DeregisterStreamConsumer": onConsumer("kinesis:DeregisterStreamConsumer"),
	"DescribeStreamConsumer":   onConsumer("kinesis:DescribeStreamConsumer"),
	"SubscribeToShard":         onConsumer("kinesis:SubscribeToShard"),
	"TagResource": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{onResource("kinesis:TagResource")(s, in)[0].RequestTags(in.Tags)}
	},
	"UntagResource": func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{onResource("kinesis:UntagResource")(s, in)[0].Key("aws:TagKeys", in.TagKeys...)}
	},
	"ListTagsForResource":  onResource("kinesis:ListTagsForResource"),
	"PutResourcePolicy":    onResource("kinesis:PutResourcePolicy"),
	"GetResourcePolicy":    onResource("kinesis:GetResourcePolicy"),
	"DeleteResourcePolicy": onResource("kinesis:DeleteResourcePolicy"),
}

// streamName is the name of the stream the request names, by name or ARN;
// "" when it names none.
func (in *authInput) streamName(s *Service) string {
	if in.StreamName != "" {
		return in.StreamName
	}
	if in.StreamARN == "" {
		return ""
	}
	if name, err := s.nameFromARN(in.StreamARN); err == nil {
		return name
	}
	// Not an ARN of this account's streams: the operation rejects it.
	return in.StreamARN[strings.LastIndex(in.StreamARN, "/")+1:]
}

// streamAccess is action on the stream with the name, with the stream's
// resource policy and tags; on every stream when the request names none.
func (s *Service) streamAccess(action, name string) awsapi.Access {
	if name == "" {
		return awsapi.Allow(action, "*")
	}
	a := awsapi.Allow(action, s.identity.ARN("kinesis", "stream/"+name))
	s.mu.RLock()
	st := s.streams[name]
	s.mu.RUnlock()
	if st == nil {
		return a
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	return a.With(st.policy).ResourceTags(st.tags)
}

// consumerAccess is action on the consumer the request names, by ARN or by
// its stream and name, with the consumer's resource policy and tags.
func (s *Service) consumerAccess(action string, in *authInput) awsapi.Access {
	arn := in.ConsumerARN
	streamName := in.streamName(s)
	if arn != "" {
		rest := arn[strings.Index(arn, "stream/")+len("stream/"):]
		streamName, _, _ = strings.Cut(rest, "/consumer/")
	}
	s.mu.RLock()
	st := s.streams[streamName]
	s.mu.RUnlock()
	if st != nil {
		st.mu.RLock()
		defer st.mu.RUnlock()
		for _, c := range st.consumers {
			if c.arn == arn || (arn == "" && c.name == in.ConsumerName) {
				return awsapi.Allow(action, c.arn).With(c.policy).ResourceTags(c.tags)
			}
		}
	}
	if arn == "" {
		// A consumer that does not exist: its ARN but for the timestamp.
		arn = s.identity.ARN("kinesis", "stream/"+streamName+"/consumer/"+in.ConsumerName)
	}
	return awsapi.Allow(action, arn)
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(r *http.Request, operation string, body []byte) error {
	fn, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the Kinesis operation " + operation + ".")
	}
	var in authInput
	awsapi.DecodeLenient(body, &in)
	if d := s.authz.Authorize(r, fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// errAccessDenied is Kinesis's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error {
	return &awsapi.Error{Status: http.StatusBadRequest, Code: "AccessDeniedException", Message: message}
}
