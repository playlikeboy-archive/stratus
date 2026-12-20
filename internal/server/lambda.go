package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/s3"
	"github.com/stratus-emulator/stratus/internal/sfn"
	"github.com/stratus-emulator/stratus/internal/sns"
)

const lambdaInvokeResource = "arn:aws:states:::lambda:invoke"

// lambdaDirOf is the directory Lambda keeps function code in: under the
// state directory when there is one, else a directory of its own under
// DataDir, created with the first function that has code and removed by
// Close.
func lambdaDirOf(cfg Config) (string, error) {
	if cfg.StateDir != "" {
		dir := filepath.Join(cfg.StateDir, "lambda")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", fmt.Errorf("creating the state directory: %w", err)
		}
		return dir, nil
	}
	base := cfg.DataDir
	if base == "" {
		base = DefaultDataDir()
	}
	return filepath.Join(base, "stratus-lambda-"+strings.ReplaceAll(awsapi.NewID(), "-", "")[:12]), nil
}

// closeLambda stops the functions' processes, pollers and asynchronous
// invocations and, without a state directory, removes their code.
func (s *Server) closeLambda() {
	if s.targets.Lambda == nil {
		return
	}
	s.targets.Lambda.Close()
	if s.stateDir == "" && s.lambdaDir != "" {
		_ = os.RemoveAll(s.lambdaDir)
	}
}

// wireLambda connects Lambda to the services that invoke it: SNS
// subscriptions of the "lambda" protocol, S3 event notifications to
// functions, and the Step Functions lambda:invoke integration and Task
// states whose Resource is a function's ARN.
func wireLambda(functions *lambda.Service, topics *sns.Service, buckets *s3.Service, machines *sfn.Service) {
	topics.RegisterProtocol("lambda", func(_ context.Context, d sns.Delivery) error {
		_, err := functions.Invoke(d.Endpoint, d.LambdaEvent(), true)
		return err
	})
	buckets.SetFunctionNotifier(func(functionARN, messageBody string) error {
		_, err := functions.Invoke(functionARN, []byte(messageBody), true)
		return err
	})
	machines.RegisterIntegration(lambdaInvokeResource, lambdaInvoke(functions))
	// A Task may name a function that does not exist yet: Step Functions
	// checks the definition, not the function, which is looked up when the
	// state runs and is then Lambda.ResourceNotFoundException if missing.
	machines.RegisterIntegrationResolver("lambda-function", func(resource string) (sfn.Integration, bool) {
		if !isFunctionARN(resource) {
			return nil, false
		}
		return lambdaTask(functions, resource), true
	})
}

// isFunctionARN tells whether a Task resource has the form of a Lambda
// function's ARN, with or without a version or an alias.
func isFunctionARN(resource string) bool {
	parts := strings.Split(resource, ":")
	return (len(parts) == 7 || len(parts) == 8) && parts[0] == "arn" && parts[2] == "lambda" &&
		parts[3] != "" && parts[4] != "" && parts[5] == "function" && parts[6] != "" && parts[len(parts)-1] != ""
}

// lambdaInvoke is the arn:aws:states:::lambda:invoke integration: its
// result is the Invoke response, with the function's answer as Payload.
func lambdaInvoke(functions *lambda.Service) sfn.Integration {
	return func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error) {
		var in struct {
			FunctionName   string
			Payload        json.RawMessage
			InvocationType string
			Qualifier      string
			ClientContext  string
			LogType        string
		}
		if err := json.Unmarshal(parameters, &in); err != nil {
			return nil, &sfn.IntegrationError{Name: "Lambda.InvalidParameterValueException", Cause: err.Error()}
		}
		if in.FunctionName == "" {
			return nil, &sfn.IntegrationError{Name: "Lambda.InvalidParameterValueException", Cause: "FunctionName is required"}
		}
		async := in.InvocationType == "Event"
		if in.InvocationType == "DryRun" {
			if !functions.FunctionExists(in.FunctionName) {
				return nil, &sfn.IntegrationError{Name: "Lambda.ResourceNotFoundException", Cause: "Function not found: " + in.FunctionName}
			}
			return json.Marshal(map[string]any{"StatusCode": 204, "Payload": ""})
		}
		res, err := functions.InvokeContext(ctx, in.FunctionName, in.Payload, async, lambda.InvokeOptions{
			Qualifier: in.Qualifier, ClientContext: in.ClientContext, LogTail: in.LogType == "Tail",
		})
		if err != nil {
			return nil, lambdaIntegrationError(err)
		}
		if res.FunctionError != "" {
			return nil, functionFailure(res.Payload)
		}
		out := map[string]any{
			"ExecutedVersion": res.ExecutedVersion,
			"StatusCode":      res.StatusCode,
			"SdkHttpMetadata": map[string]any{
				"HttpHeaders":    map[string]string{"Content-Type": "application/json", "X-Amz-Executed-Version": res.ExecutedVersion, "x-amzn-RequestId": res.RequestID},
				"HttpStatusCode": res.StatusCode,
			},
			"SdkResponseMetadata": map[string]string{"RequestId": res.RequestID},
		}
		if async {
			out["Payload"] = ""
			delete(out, "ExecutedVersion")
		} else {
			out["Payload"] = jsonOrString(res.Payload)
		}
		if res.LogResult != "" {
			out["LogResult"] = res.LogResult
		}
		return json.Marshal(out)
	}
}

// lambdaTask is the integration of a Task whose Resource is a function's
// ARN: the state's input is the payload and the function's answer is the
// result.
func lambdaTask(functions *lambda.Service, arn string) sfn.Integration {
	return func(ctx context.Context, parameters json.RawMessage) (json.RawMessage, error) {
		res, err := functions.InvokeContext(ctx, arn, parameters, false, lambda.InvokeOptions{})
		if err != nil {
			return nil, lambdaIntegrationError(err)
		}
		if res.FunctionError != "" {
			return nil, functionFailure(res.Payload)
		}
		return json.Marshal(jsonOrString(res.Payload))
	}
}

func lambdaIntegrationError(err error) error {
	var apiErr *awsapi.Error
	if errors.As(err, &apiErr) {
		return &sfn.IntegrationError{Name: "Lambda." + apiErr.Code, Cause: apiErr.Message}
	}
	return err
}

// functionFailure is the error a Task fails with when the function failed:
// the error type the function reported, with its error document as cause.
func functionFailure(payload []byte) error {
	var doc struct {
		ErrorType string `json:"errorType"`
	}
	name := "Lambda.Unknown"
	if json.Unmarshal(payload, &doc) == nil && doc.ErrorType != "" {
		name = doc.ErrorType
	}
	return &sfn.IntegrationError{Name: name, Cause: string(payload)}
}

func jsonOrString(payload []byte) any {
	if json.Valid(payload) {
		return json.RawMessage(payload)
	}
	return string(payload)
}
