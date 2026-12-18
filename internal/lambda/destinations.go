package lambda

import (
	"log/slog"
	"strings"

	"github.com/stratus-emulator/stratus/internal/sns"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

// attribute is a message attribute of a dead-letter message.
type attribute struct {
	DataType string
	Value    string
}

// send delivers a record to a destination of this emulator: an SQS queue,
// an SNS topic or another function, invoked asynchronously. A destination
// stratus cannot deliver to is logged and skipped, as a delivery that fails
// is: Lambda does not retry it either.
func (s *Service) send(dest string, body []byte, attrs map[string]attribute) {
	parts := strings.Split(dest, ":")
	if len(parts) < 6 {
		slog.Warn("lambda: the destination is not an ARN", "destination", dest)
		return
	}
	var err error
	switch parts[2] {
	case "sqs":
		if s.cfg.SQS == nil {
			break
		}
		in := sqs.SendInput{Body: string(body)}
		if len(attrs) > 0 {
			in.Attributes = map[string]sqs.MessageAttribute{}
			for k, a := range attrs {
				v := a.Value
				in.Attributes[k] = sqs.MessageAttribute{DataType: a.DataType, StringValue: &v}
			}
		}
		if strings.HasSuffix(parts[5], ".fifo") {
			in.GroupID, in.DeduplicationID = "lambda", digestBase64(body)
		}
		_, err = s.cfg.SQS.Send(parts[5], in)
	case "sns":
		if s.cfg.SNS == nil {
			break
		}
		in := sns.PublishInput{Message: string(body)}
		if len(attrs) > 0 {
			in.Attributes = map[string]sns.MessageAttribute{}
			for k, a := range attrs {
				v := a.Value
				in.Attributes[k] = sns.MessageAttribute{DataType: a.DataType, StringValue: &v}
			}
		}
		_, err = s.cfg.SNS.Publish(dest, in)
	case "lambda":
		_, err = s.invokeAsync(dest, "", body)
	default:
		slog.Warn("lambda: stratus does not deliver to this kind of destination", "destination", dest)
		return
	}
	if err != nil {
		slog.Warn("lambda: delivering to a destination failed", "destination", dest, "error", err)
	}
}
