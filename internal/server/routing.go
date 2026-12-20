package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// Cross-account addressing: a request names the resource it is for, and
// when that is a resource of another account, by its ARN or its queue URL,
// the request is that account's to serve. The server reads the name before
// it hands the request over; the services know only their own account.

// maxPeek is how much of a request's body is read to find the resource it
// names. A longer body is served by the caller's account.
const maxPeek = 16 << 20

// resourceFields are the parameters by which a request of a JSON-protocol
// service names the resource it is for, where that may be an ARN. DynamoDB
// is not among them: its tables are named, not addressed by ARN, here.
var resourceFields = map[string][]string{
	"kinesis":        {"StreamARN", "ResourceARN", "ConsumerARN"},
	"secretsmanager": {"SecretId"},
	"states":         {"stateMachineArn", "executionArn", "resourceArn"},
	"events":         {"EventBusName"},
}

// snsFields are the parameters by which an SNS request names its topic or
// subscription.
var snsFields = []string{"TopicArn", "SubscriptionArn", "TargetArn", "ResourceArn"}

// resourceAccount is the account of the resource the request of service
// names; empty when it names none, or none with an account.
func resourceAccount(service string, r *http.Request) string {
	switch service {
	case "sqs":
		return queueAccount(r)
	case "sns":
		form := peekForm(r)
		for _, name := range snsFields {
			if arn := form.Get(name); strings.HasPrefix(arn, "arn:aws:sns:") {
				return awsapi.ARNAccount(arn)
			}
		}
	case "lambda":
		// The function is in the path: /2015-03-31/functions/<name or ARN>/...
		for _, part := range strings.Split(r.URL.Path, "/") {
			if strings.HasPrefix(part, "arn:aws:lambda:") {
				return awsapi.ARNAccount(part)
			}
		}
	default:
		fields, ok := resourceFields[service]
		if !ok {
			return ""
		}
		body := peekBody(r)
		if !bytes.Contains(body, []byte(`"arn:aws:`)) {
			return ""
		}
		var in map[string]json.RawMessage
		if json.Unmarshal(body, &in) != nil {
			return ""
		}
		if service == "events" {
			// PutEvents names the bus in each entry: the first one decides.
			var entries []struct{ EventBusName string }
			if json.Unmarshal(in["Entries"], &entries) == nil && len(entries) > 0 {
				if id := awsapi.ARNAccount(entries[0].EventBusName); id != "" {
					return id
				}
			}
		}
		for _, name := range fields {
			var arn string
			if json.Unmarshal(in[name], &arn) == nil && strings.HasPrefix(arn, "arn:") {
				if id := awsapi.ARNAccount(arn); id != "" {
					return id
				}
			}
		}
	}
	return ""
}

// queueAccount is the account of the queue an SQS request is for: the
// QueueOwnerAWSAccountId of GetQueueUrl, else the account in the queue's
// URL, given as QueueUrl or as the path the request is sent to.
func queueAccount(r *http.Request) string {
	if id := pathAccount(r.URL.Path); id != "" {
		return id
	}
	var owner, queueURL string
	body := peekBody(r)
	if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 && trimmed[0] == '{' {
		if !bytes.Contains(body, []byte(`"QueueUrl"`)) && !bytes.Contains(body, []byte(`"QueueOwnerAWSAccountId"`)) {
			return ""
		}
		var in struct {
			QueueUrl               string //nolint:revive // the wire name
			QueueOwnerAWSAccountId string //nolint:revive // the wire name
		}
		if json.Unmarshal(body, &in) != nil {
			return ""
		}
		owner, queueURL = in.QueueOwnerAWSAccountId, in.QueueUrl
	} else {
		form := formOf(r, body)
		owner, queueURL = form.Get("QueueOwnerAWSAccountId"), form.Get("QueueUrl")
	}
	if awsapi.IsAccountID(owner) {
		return owner
	}
	return refAccount(queueURL)
}

// peekBody reads the request's body and puts it back, so that the service
// reads it again. A body longer than maxPeek is returned cut.
func peekBody(r *http.Request) []byte {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	body := r.Body
	read, _ := io.ReadAll(io.LimitReader(body, maxPeek))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(read), body), body}
	return read
}

// peekForm is the parameters of a query-protocol request, from its URL and
// its body, which stays readable.
func peekForm(r *http.Request) url.Values { return formOf(r, peekBody(r)) }

func formOf(r *http.Request, body []byte) url.Values {
	form := r.URL.Query()
	if len(body) > 0 {
		if posted, err := url.ParseQuery(string(body)); err == nil {
			for k, v := range posted {
				form[k] = v
			}
		}
	}
	return form
}
