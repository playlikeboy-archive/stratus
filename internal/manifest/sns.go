package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/sns"
)

type SNS struct {
	// Persistence keeps the data of every topic and its subscriptions across
	// a restart of an emulator given -state-dir; unset, it follows the manifest's.
	Persistence *bool   `yaml:"persistence"`
	Topics      []Topic `yaml:"topics"`
}

// Topic is an SNS topic; a name ending in ".fifo" makes a FIFO topic.
type Topic struct {
	Name        string `yaml:"name"`
	DisplayName string `yaml:"displayName"`
	// ContentBasedDeduplication applies to a FIFO topic.
	ContentBasedDeduplication bool `yaml:"contentBasedDeduplication"`
	// MaximumMessageSize is the topic's MaximumMessageSize in bytes, 1024 to
	// 1048576; 0 leaves SNS's default of 262144.
	MaximumMessageSize int                 `yaml:"maximumMessageSize"`
	Subscriptions      []TopicSubscription `yaml:"subscriptions"`
	// Persistence keeps the data of this topic and its subscriptions across a
	// restart of an emulator given -state-dir; unset, it follows the service's.
	Persistence *bool `yaml:"persistence"`
}

// TopicSubscription subscribes a queue of this manifest to a topic.
type TopicSubscription struct {
	Queue              string `yaml:"queue"`
	RawMessageDelivery bool   `yaml:"rawMessageDelivery"`
	// FilterPolicy is the policy as YAML; it is sent to SNS as JSON.
	FilterPolicy map[string]any `yaml:"filterPolicy"`
	// FilterPolicyScope is MessageAttributes (the default) or MessageBody.
	FilterPolicyScope string `yaml:"filterPolicyScope"`
}

// validate checks the topics; queues are the names of the manifest's queues.
func (s SNS) validate(queues map[string]bool) error {
	topics := map[string]bool{}
	for i, t := range s.Topics {
		switch {
		case t.Name == "":
			return fmt.Errorf("sns.topics[%d]: name is required", i)
		case topics[t.Name]:
			return fmt.Errorf("sns.topics: %q is declared twice", t.Name)
		case t.ContentBasedDeduplication && !strings.HasSuffix(t.Name, ".fifo"):
			return fmt.Errorf("sns.topics: %q sets contentBasedDeduplication but is not a FIFO topic: its name must end in .fifo", t.Name)
		case t.MaximumMessageSize != 0 && (t.MaximumMessageSize < 1024 || t.MaximumMessageSize > 1048576):
			return fmt.Errorf("sns.topics: %q has maximumMessageSize %d; it is 1024 to 1048576 bytes", t.Name, t.MaximumMessageSize)
		}
		topics[t.Name] = true
		for j, sub := range t.Subscriptions {
			switch {
			case sub.Queue == "":
				return fmt.Errorf("sns.topics: %q: subscriptions[%d] needs a queue", t.Name, j)
			case !queues[sub.Queue]:
				return fmt.Errorf("sns.topics: %q subscribes the queue %q, which is not declared", t.Name, sub.Queue)
			case strings.HasSuffix(sub.Queue, ".fifo") && !strings.HasSuffix(t.Name, ".fifo"):
				return fmt.Errorf("sns.topics: %q subscribes the FIFO queue %q; SNS delivers to FIFO queues only from FIFO topics", t.Name, sub.Queue)
			case sub.FilterPolicyScope != "" && sub.FilterPolicyScope != "MessageAttributes" && sub.FilterPolicyScope != "MessageBody":
				return fmt.Errorf("sns.topics: %q: the subscription of %q has filterPolicyScope %q; it is MessageAttributes or MessageBody", t.Name, sub.Queue, sub.FilterPolicyScope)
			}
		}
	}
	return nil
}

// checkBucketTopic checks a bucket notification to a topic of the manifest.
func (s SNS) checkBucketTopic(bucket string, n BucketNotification) error {
	if n.Queue != "" {
		return fmt.Errorf("s3.buckets: %q has a notification with both a queue and a topic; give one", bucket)
	}
	for _, t := range s.Topics {
		if t.Name == n.Topic {
			if strings.HasSuffix(t.Name, ".fifo") {
				return fmt.Errorf("s3.buckets: %q notifies the FIFO topic %q; S3 delivers only to standard topics", bucket, n.Topic)
			}
			return nil
		}
	}
	return fmt.Errorf("s3.buckets: %q notifies the topic %q, which is not declared", bucket, n.Topic)
}

// apply creates the topics and their subscriptions, or gives those that
// exist, as after a restore, the manifest's settings.
func (s SNS) apply(identity awsapi.Identity, topics *sns.Service) error {
	for _, t := range s.Topics {
		attrs := map[string]string{"DisplayName": t.DisplayName, "MaximumMessageSize": ""}
		if t.MaximumMessageSize != 0 {
			attrs["MaximumMessageSize"] = strconv.Itoa(t.MaximumMessageSize)
		}
		if strings.HasSuffix(t.Name, ".fifo") {
			attrs["ContentBasedDeduplication"] = strconv.FormatBool(t.ContentBasedDeduplication)
		}
		arn, err := topics.EnsureTopic(t.Name, attrs)
		if err != nil {
			if errors.Is(err, sns.ErrKindMismatch) {
				return conflict("sns topic", t.Name, err)
			}
			return fmt.Errorf("sns topic %q: %w", t.Name, err)
		}
		for _, sub := range t.Subscriptions {
			attrs := map[string]string{
				"RawMessageDelivery": strconv.FormatBool(sub.RawMessageDelivery),
				"FilterPolicy":       "",
				"FilterPolicyScope":  sub.FilterPolicyScope,
			}
			if sub.FilterPolicy != nil {
				policy, err := policyJSON(sub.FilterPolicy)
				if err != nil {
					return fmt.Errorf("sns topic %q: the filter policy of the subscription of %q: %w", t.Name, sub.Queue, err)
				}
				attrs["FilterPolicy"] = policy
			}
			if _, err := topics.EnsureSubscription(arn, "sqs", identity.ARN("sqs", sub.Queue), attrs); err != nil {
				return fmt.Errorf("sns topic %q: the subscription of %q: %w", t.Name, sub.Queue, err)
			}
		}
	}
	return nil
}

// policyJSON writes a filter policy as JSON, leaving <, > and & as they are:
// they are numeric operators, and the policy is shown as it was declared.
func policyJSON(policy map[string]any) (string, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(policy); err != nil {
		return "", err
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}
