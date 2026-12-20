package lambda_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

func (e *env) createNativeFunction(t *testing.T, name string, code []byte, timeout int32, env map[string]string) {
	t.Helper()
	_, err := e.lambda.CreateFunction(t.Context(), &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name), Runtime: types.RuntimeProvidedal2023, Handler: aws.String("handler.main"),
		Role: aws.String(role), Code: &types.FunctionCode{ZipFile: code}, Timeout: aws.Int32(timeout),
		Environment: &types.Environment{Variables: env},
	})
	if err != nil {
		t.Fatalf("CreateFunction(%s): %v", name, err)
	}
}

func TestSDKNativeFunction(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createNativeFunction(t, "native", bootstrapZip(t), 3, map[string]string{"GREETING": "hello"})

	invoke := func(payload string, logs bool) *awslambda.InvokeOutput {
		t.Helper()
		in := &awslambda.InvokeInput{FunctionName: aws.String("native"), Payload: []byte(payload)}
		if logs {
			in.LogType = types.LogTypeTail
		}
		res, err := e.lambda.Invoke(ctx, in)
		if err != nil {
			t.Fatalf("Invoke(%s): %v", payload, err)
		}
		return res
	}

	res := invoke(`{"n":1}`, true)
	if res.FunctionError != nil {
		t.Fatalf("Invoke failed: %s", res.Payload)
	}
	out := decode(t, res.Payload)
	if out["greeting"] != "hello" || out["handler"] != "handler.main" || out["function"] != "native" || out["version"] != "$LATEST" ||
		out["arn"] != "arn:aws:lambda:eu-central-1:000000000000:function:native" || out["deadline"] == "" || out["count"] != float64(1) {
		t.Errorf("the function saw %v", out)
	}
	logs, _ := base64.StdEncoding.DecodeString(aws.ToString(res.LogResult))
	if !strings.Contains(string(logs), `handling `) || !strings.Contains(string(logs), `{"n":1}`) {
		t.Errorf("LogResult = %q, want the function's output", logs)
	}

	// The process stays warm: the second invocation is its second.
	if out := decode(t, invoke(`{"n":2}`, false).Payload); out["count"] != float64(2) {
		t.Errorf("second invocation saw count %v, want 2 from the same process", out["count"])
	}

	res = invoke(`{"action":"fail"}`, false)
	if aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "BadThing") {
		t.Errorf("a reported error = %v %s", res.FunctionError, res.Payload)
	}
	// An error leaves the process running.
	if out := decode(t, invoke(`{}`, false).Payload); out["count"] != float64(4) {
		t.Errorf("after an error the count is %v, want 4 from the same process", out["count"])
	}

	res = invoke(`{"action":"crash"}`, false)
	if aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "Runtime.ExitError") {
		t.Errorf("a crash = %v %s", res.FunctionError, res.Payload)
	}
	if out := decode(t, invoke(`{}`, false).Payload); out["count"] != float64(1) {
		t.Errorf("after a crash the count is %v, want 1 from a new process", out["count"])
	}

	res = invoke(`{"action":"sleep","seconds":10}`, false)
	if aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "Sandbox.Timedout") {
		t.Errorf("a timeout = %v %s", res.FunctionError, res.Payload)
	}

	// An update replaces the process with one of the new configuration.
	if _, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("native"), Environment: &types.Environment{Variables: map[string]string{"GREETING": "bye"}},
	}); err != nil {
		t.Fatal(err)
	}
	if out := decode(t, invoke(`{}`, false).Payload); out["greeting"] != "bye" || out["count"] != float64(1) {
		t.Errorf("after an update the function saw %v, want the new variable in a new process", out)
	}
}

func TestSDKNativeFunctionInitError(t *testing.T) {
	e := newEnv(t)
	e.createNativeFunction(t, "broken", bootstrapZip(t), 3, map[string]string{"FAIL_INIT": "1"})
	res, err := e.lambda.Invoke(t.Context(), &awslambda.InvokeInput{FunctionName: aws.String("broken")})
	if err != nil || aws.ToString(res.FunctionError) != "Unhandled" || !strings.Contains(string(res.Payload), "InitBroken") {
		t.Errorf("Invoke of a function whose init fails = %v %s, %v", res.FunctionError, res.Payload, err)
	}
}

func TestSDKNativeFunctionWithoutBootstrap(t *testing.T) {
	e := newEnv(t)
	e.createNativeFunction(t, "empty", zipOf(t, map[string][]byte{"main.go": []byte("package main")}, nil), 3, nil)
	res, err := e.lambda.Invoke(t.Context(), &awslambda.InvokeInput{FunctionName: aws.String("empty")})
	if err != nil || !strings.Contains(string(res.Payload), "Runtime.InvalidEntrypoint") {
		t.Errorf("Invoke without a bootstrap = %v %s, %v", res.FunctionError, res.Payload, err)
	}
}

func TestZipEntriesOutsideTheFunctionAreRefused(t *testing.T) {
	e := newEnv(t)
	for i, name := range []string{"../escaped", "a/../../escaped", "/abs/escaped"} {
		code := zipOf(t, map[string][]byte{name: []byte("x"), "bootstrap": []byte("#!/bin/sh\n")}, map[string]os.FileMode{"bootstrap": 0o755})
		fn := "evil" + string(rune('a'+i))
		e.createNativeFunction(t, fn, code, 3, nil)
		res, err := e.lambda.Invoke(t.Context(), &awslambda.InvokeInput{FunctionName: aws.String(fn)})
		if err != nil || !strings.Contains(string(res.Payload), "Runtime.InvalidEntrypoint") || !strings.Contains(string(res.Payload), "outside") && !strings.Contains(string(res.Payload), "absolute") {
			t.Errorf("Invoke of a zip with %q = %s, %v; want it refused", name, res.Payload, err)
		}
	}
	for _, p := range []string{filepath.Join(e.dir, "escaped"), filepath.Join(e.dir, "run", "escaped"), "/abs/escaped"} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("a zip entry escaped to %s", p)
		}
	}
}

// The Runtime API hands ClientContext to the runtime as JSON, which is what
// the runtime interface clients parse; Invoke takes it base64-encoded and
// refuses what is not base64 of a JSON object.
func TestSDKNativeClientContext(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createNativeFunction(t, "native", bootstrapZip(t), 3, nil)

	const doc = `{"client": {"installation_id": "i-1", "app_title": "shop"},
 "custom": {"k": "v"}, "env": {"locale": "pl"}}`
	res, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String("native"), Payload: []byte(`{}`),
		ClientContext: aws.String(base64.StdEncoding.EncodeToString([]byte(doc))),
	})
	if err != nil || res.FunctionError != nil {
		t.Fatalf("Invoke = %+v, %v", res, err)
	}
	header, _ := decode(t, res.Payload)["clientContext"].(string)
	var got struct {
		Client struct {
			InstallationID string `json:"installation_id"`
			AppTitle       string `json:"app_title"`
		} `json:"client"`
		Custom map[string]string `json:"custom"`
		Env    map[string]string `json:"env"`
	}
	if err := json.Unmarshal([]byte(header), &got); err != nil {
		t.Fatalf("Lambda-Runtime-Client-Context = %q, not JSON: %v", header, err)
	}
	if got.Client.InstallationID != "i-1" || got.Client.AppTitle != "shop" || got.Custom["k"] != "v" || got.Env["locale"] != "pl" {
		t.Errorf("Lambda-Runtime-Client-Context = %q", header)
	}

	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("native"), Payload: []byte(`{}`)})
	if err != nil || decode(t, res.Payload)["clientContext"] != "" {
		t.Errorf("without ClientContext the runtime saw %s, %v", res.Payload, err)
	}

	var invalid *types.InvalidRequestContentException
	// Invoke documents ClientContext as up to 3,583 bytes of base64: what it
	// holds is not checked.
	for _, bad := range []string{"not base64!", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("x"), 2700))} {
		if _, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{
			FunctionName: aws.String("native"), Payload: []byte(`{}`), ClientContext: aws.String(bad),
		}); !errors.As(err, &invalid) {
			t.Errorf("ClientContext %.20q: %v, want InvalidRequestContentException", bad, err)
		}
	}
	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String("native"), Payload: []byte(`{}`),
		ClientContext: aws.String(base64.StdEncoding.EncodeToString([]byte("plain text"))),
	})
	if err != nil || decode(t, res.Payload)["clientContext"] != "plain text" {
		t.Errorf("a ClientContext that is not JSON: the runtime saw %s, %v", res.Payload, err)
	}
}
