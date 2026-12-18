package server

import (
	"archive/zip"
	"bytes"
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

const lambdaStateManifest = `
sqs:
  queues:
    - name: jobs
lambda:
  functions:
    - name: declared
      endpoint: http://127.0.0.1:9/
      eventSources:
        - queue: jobs
          batchSize: 3
    - name: scratch
      endpoint: http://127.0.0.1:9/
      persistence: false
`

func lambdaClient(url string) *awslambda.Client {
	return awslambda.New(awslambda.Options{
		Region: "eu-central-1", BaseEndpoint: aws.String(url),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
}

func tinyZip(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("bootstrap")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte("#!/bin/sh\n"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// Functions, their code, versions, aliases and mappings survive a restart
// with a state directory; a reset leaves only the manifest's functions.
func TestLambdaStateIsKept(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	first := newStateServer(t, dir, lambdaStateManifest)
	srv := httptest.NewServer(first)
	lc := lambdaClient(srv.URL)
	created, err := lc.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("made"), Role: aws.String("arn:aws:iam::000000000000:role/r"),
		Runtime: types.RuntimeProvidedal2023, Handler: aws.String("x"), Code: &types.FunctionCode{ZipFile: tinyZip(t)},
		Environment: &types.Environment{Variables: map[string]string{"A": "1"}},
	})
	if err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	if _, err := lc.PublishVersion(ctx, &awslambda.PublishVersionInput{FunctionName: aws.String("made")}); err != nil {
		t.Fatal(err)
	}
	if _, err := lc.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("made"), Name: aws.String("live"), FunctionVersion: aws.String("1")}); err != nil {
		t.Fatal(err)
	}
	srv.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newStateServer(t, dir, lambdaStateManifest)
	defer func() { _ = second.Close() }()
	srv = httptest.NewServer(second)
	defer srv.Close()
	lc = lambdaClient(srv.URL)
	got, err := lc.GetFunction(ctx, &awslambda.GetFunctionInput{FunctionName: aws.String("made"), Qualifier: aws.String("live")})
	if err != nil {
		t.Fatalf("GetFunction after the restart: %v", err)
	}
	if aws.ToString(got.Configuration.CodeSha256) != aws.ToString(created.CodeSha256) || aws.ToString(got.Configuration.Version) != "1" ||
		got.Configuration.Environment.Variables["A"] != "1" {
		t.Errorf("function after the restart = %+v", got.Configuration)
	}
	mappings, err := lc.ListEventSourceMappings(ctx, &awslambda.ListEventSourceMappingsInput{FunctionName: aws.String("declared")})
	if err != nil || len(mappings.EventSourceMappings) != 1 || aws.ToInt32(mappings.EventSourceMappings[0].BatchSize) != 3 {
		t.Errorf("mappings of declared after the restart = %+v, %v", mappings, err)
	}
	if !second.targets.Lambda.FunctionExists("scratch") {
		t.Error("a function the manifest declares without persistence is not created again")
	}

	if err := second.Reset(); err != nil {
		t.Fatal(err)
	}
	if second.targets.Lambda.FunctionExists("made") {
		t.Error("a function made through the API survived a reset")
	}
	if !second.targets.Lambda.FunctionExists("declared") {
		t.Error("the manifest's function is gone after a reset")
	}
	mappings, err = lc.ListEventSourceMappings(ctx, &awslambda.ListEventSourceMappingsInput{})
	if err != nil || len(mappings.EventSourceMappings) != 1 {
		t.Errorf("mappings after a reset = %+v, %v", mappings, err)
	}
}
