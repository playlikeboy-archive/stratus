package lambda_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/dynamodb"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/kinesis"
	"github.com/stratus-emulator/stratus/internal/lambda"
	"github.com/stratus-emulator/stratus/internal/sqs"
)

var identity = awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}

const role = "arn:aws:iam::000000000000:role/test"

// env is Lambda with the services it reads from behind one endpoint, as the
// emulator serves them.
type env struct {
	url     string
	dir     string
	svc     *lambda.Service
	queues  *sqs.Service
	streams *kinesis.Service
	tables  *dynamodb.Service
	lambda  *awslambda.Client
	sqs     *awssqs.Client
}

func creds() aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})
}

func newEnv(t *testing.T) *env {
	t.Helper()
	c := clock.System{}
	queues := sqs.New(identity, c)
	streams := kinesis.New(identity, c)
	tables := dynamodb.New(identity, c)
	dir := t.TempDir()
	svc := lambda.New(lambda.Config{Identity: identity, Clock: c, Dir: dir, SQS: queues, Kinesis: streams, DynamoDB: tables})
	lambda.SetFastRetries(svc)
	t.Cleanup(svc.Close)
	gw := gateway.New(queues, streams, tables, svc)
	gw.Register(tables.StreamsAPI())
	mux := http.NewServeMux()
	mux.Handle(lambda.ControlPath, svc.ControlHandler())
	mux.Handle("/", gw)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &env{
		url: srv.URL, dir: dir, svc: svc, queues: queues, streams: streams, tables: tables,
		lambda: awslambda.New(awslambda.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds()}),
		sqs:    awssqs.New(awssqs.Options{Region: identity.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds()}),
	}
}

// rie is an HTTP endpoint that plays the Runtime Interface Emulator: each
// invocation is handed to handle, and its answer written back.
type rie struct {
	*httptest.Server
	mu       sync.Mutex
	payloads [][]byte
}

func newRIE(t *testing.T, handle func(payload []byte) (status int, header http.Header, body string)) *rie {
	t.Helper()
	r := &rie{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost || req.URL.Path != "/2015-03-31/functions/function/invocations" {
			http.NotFound(w, req)
			return
		}
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.payloads = append(r.payloads, body)
		r.mu.Unlock()
		status, header, out := handle(body)
		for k, vs := range header {
			w.Header()[k] = vs
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, out)
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *rie) received() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.payloads))
	copy(out, r.payloads)
	return out
}

// echo answers every invocation with its payload.
func echo(payload []byte) (int, http.Header, string) { return 200, nil, string(payload) }

// createEndpointFunction creates a function backed by the endpoint.
func (e *env) createEndpointFunction(t *testing.T, name, endpoint string) {
	t.Helper()
	_, err := e.lambda.CreateFunction(t.Context(), &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name), Role: aws.String(role), PackageType: types.PackageTypeImage,
		Code:    &types.FunctionCode{ImageUri: aws.String("000000000000.dkr.ecr.eu-central-1.amazonaws.com/" + name + ":latest")},
		Tags:    map[string]string{lambda.EndpointTag: endpoint},
		Timeout: aws.Int32(2),
	})
	if err != nil {
		t.Fatalf("CreateFunction(%s): %v", name, err)
	}
}

func zipOf(t *testing.T, files map[string][]byte, modes map[string]os.FileMode) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, data := range files {
		h := &zip.FileHeader{Name: name, Method: zip.Deflate}
		mode := os.FileMode(0o644)
		if m, ok := modes[name]; ok {
			mode = m
		}
		h.SetMode(mode)
		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

var (
	bootstrapOnce sync.Once
	bootstrapBin  []byte
	bootstrapErr  error
)

// bootstrapZip builds testdata/bootstrap for this machine and zips it as an
// executable bootstrap.
func bootstrapZip(t *testing.T) []byte {
	t.Helper()
	bootstrapOnce.Do(func() {
		dir, err := os.MkdirTemp("", "stratus-bootstrap-")
		if err != nil {
			bootstrapErr = err
			return
		}
		defer func() { _ = os.RemoveAll(dir) }()
		out := filepath.Join(dir, "bootstrap")
		cmd := exec.Command("go", "build", "-o", out, "./testdata/bootstrap")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if msg, err := cmd.CombinedOutput(); err != nil {
			bootstrapErr = &buildError{string(msg), err}
			return
		}
		bootstrapBin, bootstrapErr = os.ReadFile(out)
	})
	if bootstrapErr != nil {
		t.Fatalf("building the test bootstrap: %v", bootstrapErr)
	}
	return zipOf(t, map[string][]byte{"bootstrap": bootstrapBin}, map[string]os.FileMode{"bootstrap": 0o755})
}

type buildError struct {
	output string
	err    error
}

func (e *buildError) Error() string { return e.err.Error() + ": " + e.output }

// eventually polls cond until it holds, for up to a generous time on a
// loaded machine.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func decode(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatalf("decoding %s: %v", data, err)
	}
	return v
}

func contains(haystack, needle string) bool { return strings.Contains(haystack, needle) }
