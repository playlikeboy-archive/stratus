package lambda_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

// A function's Timeout goes up to 1800 seconds.
func TestSDKTimeoutMaximum(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, echo)
	e.createEndpointFunction(t, "fn", r.URL)

	out, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("fn"), Timeout: aws.Int32(1800),
	})
	if err != nil || aws.ToInt32(out.Timeout) != 1800 {
		t.Fatalf("UpdateFunctionConfiguration with Timeout 1800 = %v, %v", out, err)
	}
	var invalid *types.InvalidParameterValueException
	if _, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("fn"), Timeout: aws.Int32(1801),
	}); !errors.As(err, &invalid) {
		t.Errorf("Timeout 1801: %v, want InvalidParameterValueException", err)
	}
	image := &types.FunctionCode{ImageUri: aws.String("000000000000.dkr.ecr.eu-central-1.amazonaws.com/long:latest")}
	created, err := e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("long"), Role: aws.String(role), PackageType: types.PackageTypeImage, Code: image, Timeout: aws.Int32(1800),
	})
	if err != nil || aws.ToInt32(created.Timeout) != 1800 {
		t.Fatalf("CreateFunction with Timeout 1800 = %v, %v", created, err)
	}
	if _, err := e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("longer"), Role: aws.String(role), PackageType: types.PackageTypeImage, Code: image, Timeout: aws.Int32(1801),
	}); !errors.As(err, &invalid) {
		t.Errorf("CreateFunction with Timeout 1801: %v, want InvalidParameterValueException", err)
	}
}

// An asynchronous invocation takes a payload of up to 1 MB.
func TestSDKAsyncPayloadLimit(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, echo)
	e.createEndpointFunction(t, "fn", r.URL)

	payload := func(size int) []byte {
		return append(append([]byte(`{"pad":"`), bytes.Repeat([]byte("x"), size-len(`{"pad":""}`))...), `"}`...)
	}
	full := payload(1024 * 1024)
	out, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), InvocationType: types.InvocationTypeEvent, Payload: full})
	if err != nil || out.StatusCode != 202 {
		t.Fatalf("Invoke Event with 1 MB = %+v, %v", out, err)
	}
	eventually(t, "the 1 MB event reaches the function", func() bool {
		got := r.received()
		return len(got) == 1 && bytes.Equal(got[0], full)
	})
	var tooLarge *types.RequestTooLargeException
	if _, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{
		FunctionName: aws.String("fn"), InvocationType: types.InvocationTypeEvent, Payload: payload(1024*1024 + 1),
	}); !errors.As(err, &tooLarge) {
		t.Errorf("Invoke Event over 1 MB: %v, want RequestTooLargeException", err)
	}
}

// An alias name may start with a digit; it may not be digits only, which
// would read as a version.
func TestSDKAliasNames(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, echo)
	e.createEndpointFunction(t, "fn", r.URL)
	if _, err := e.lambda.PublishVersion(ctx, &awslambda.PublishVersionInput{FunctionName: aws.String("fn")}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"1live", "2024-06-release", "9_x"} {
		alias, err := e.lambda.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("fn"), Name: aws.String(name), FunctionVersion: aws.String("1")})
		if err != nil || aws.ToString(alias.AliasArn) != "arn:aws:lambda:eu-central-1:000000000000:function:fn:"+name {
			t.Fatalf("CreateAlias(%s) = %+v, %v", name, alias, err)
		}
		res, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Qualifier: aws.String(name), Payload: []byte(`{}`)})
		if err != nil || aws.ToString(res.ExecutedVersion) != "1" {
			t.Errorf("Invoke through alias %s = %+v, %v", name, res, err)
		}
		if got, err := e.lambda.GetAlias(ctx, &awslambda.GetAliasInput{FunctionName: aws.String("fn"), Name: aws.String(name)}); err != nil || aws.ToString(got.Name) != name {
			t.Errorf("GetAlias(%s) = %+v, %v", name, got, err)
		}
	}
	var invalid *types.InvalidParameterValueException
	for _, name := range []string{"123", "a.b"} {
		if _, err := e.lambda.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("fn"), Name: aws.String(name), FunctionVersion: aws.String("1")}); !errors.As(err, &invalid) {
			t.Errorf("CreateAlias(%s): %v, want InvalidParameterValueException", name, err)
		}
	}
}
