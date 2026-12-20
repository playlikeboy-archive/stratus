package server

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

const snsPublishResource = "arn:aws:states:::sns:publish"

// s3NotificationSubject is the subject of the S3 event messages SNS sends.
const s3NotificationSubject = "Amazon S3 Notification"

// wireSNS connects the account's SNS to the services it delivers to and
// that publish to it: its subscriptions of queues and the Step Functions
// sns:publish integration. S3's notifications to topics are wired once, for
// every account, by wireBuckets.
func wireSNS(a *account) {
	a.targets.SNS.RegisterProtocol("sqs", snsToQueue(a))
	a.targets.SFN.RegisterIntegration(snsPublishResource, snsPublish(a))
}

// snsToQueue delivers a message of a topic to a queue of this emulator, in
// the topic's account or the one the queue's ARN names: the envelope, or
// with raw delivery the message with its attributes. A FIFO queue gets the
// message's group and deduplication id.
func snsToQueue(a *account) sns.DeliverFunc {
	return func(_ context.Context, d sns.Delivery) error {
		name := d.Endpoint[strings.LastIndex(d.Endpoint, ":")+1:]
		in := sqs.SendInput{Body: d.Body, FromTopic: true}
		if d.Raw {
			in.Attributes = make(map[string]sqs.MessageAttribute, len(d.Attributes))
			for k, a := range d.Attributes {
				in.Attributes[k] = sqs.MessageAttribute(a)
			}
		}
		if strings.HasSuffix(name, ".fifo") {
			in.GroupID, in.DeduplicationID = d.GroupID, d.DeduplicationID
			if in.DeduplicationID == "" {
				in.DeduplicationID = d.MessageID
			}
		}
		_, err := a.peer(d.Endpoint).targets.SQS.Send(name, in)
		return err
	}
}

// snsPublish is the Step Functions integration that publishes to a topic of
// this emulator, in the state machine's account or the one the topic's ARN
// names.
func snsPublish(a *account) sfn.Integration {
	return func(_ context.Context, parameters json.RawMessage) (json.RawMessage, error) {
		var in struct {
			TopicArn               string //nolint:revive // the wire name
			TargetArn              string //nolint:revive // the wire name
			PhoneNumber            string
			Message                json.RawMessage
			Subject                string
			MessageStructure       string
			MessageAttributes      map[string]sns.MessageAttribute
			MessageGroupId         string //nolint:revive // the wire name
			MessageDeduplicationId string //nolint:revive // the wire name
		}
		if err := json.Unmarshal(parameters, &in); err != nil {
			return nil, &sfn.IntegrationError{Name: "SNS.InvalidParameterException", Cause: err.Error()}
		}
		topicARN := in.TopicArn
		if topicARN == "" {
			topicARN = in.TargetArn
		}
		if topicARN == "" || in.PhoneNumber != "" {
			return nil, &sfn.IntegrationError{Name: "SNS.InvalidParameterException",
				Cause: "stratus publishes to a TopicArn or a TargetArn of a topic; SMS is not emulated"}
		}
		out, err := a.peer(topicARN).targets.SNS.Publish(topicARN, sns.PublishInput{
			Message:          messageBody(in.Message),
			Subject:          in.Subject,
			MessageStructure: in.MessageStructure,
			Attributes:       in.MessageAttributes,
			GroupID:          in.MessageGroupId,
			DeduplicationID:  in.MessageDeduplicationId,
		})
		if err != nil {
			var apiErr *awsapi.Error
			if errors.As(err, &apiErr) {
				return nil, &sfn.IntegrationError{Name: "SNS." + apiErr.Code, Cause: apiErr.Message}
			}
			return nil, err
		}
		result := map[string]string{"MessageId": out.MessageID}
		if out.SequenceNumber != "" {
			result["SequenceNumber"] = out.SequenceNumber
		}
		return json.Marshal(result)
	}
}
