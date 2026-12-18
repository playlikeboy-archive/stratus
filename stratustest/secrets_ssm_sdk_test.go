package stratustest_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"

	"github.com/stratus-emulator/stratus/stratustest"
)

const configManifest = `
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
ssm:
  parameters:
    - name: /app/feature-flag
      value: "on"
    - name: /app/hosts
      value: a.example.com,b.example.com
      type: StringList
    - name: /app/api-key
      value: k-123
      type: SecureString
`

func configClients(srv *stratustest.Server) (*secretsmanager.Client, *ssm.Client) {
	return secretsmanager.New(secretsmanager.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()}),
		ssm.New(ssm.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
}

func TestManifestSecretsAndParametersAreReadable(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(configManifest))
	ctx := t.Context()
	secrets, params := configClients(srv)

	got, err := secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db/password")})
	if err != nil || *got.SecretString != "hunter2" {
		t.Fatalf("GetSecretValue = %+v, %v", got, err)
	}
	byPath, err := params.GetParametersByPath(ctx, &ssm.GetParametersByPathInput{Path: aws.String("/app"), WithDecryption: aws.Bool(true)})
	if err != nil || len(byPath.Parameters) != 3 {
		t.Fatalf("GetParametersByPath = %+v, %v", byPath, err)
	}
	values := map[string]string{}
	for _, p := range byPath.Parameters {
		values[*p.Name] = *p.Value
	}
	if values["/app/feature-flag"] != "on" || values["/app/hosts"] != "a.example.com,b.example.com" || values["/app/api-key"] != "k-123" {
		t.Fatalf("values = %v", values)
	}
}

func TestSecretsAndParametersResetToTheManifest(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(configManifest))
	ctx := t.Context()
	secrets, params := configClients(srv)

	if _, err := secrets.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{SecretId: aws.String("db/password"), SecretString: aws.String("rotated")}); err != nil {
		t.Fatal(err)
	}
	if _, err := secrets.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: aws.String("extra"), SecretString: aws.String("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := params.PutParameter(ctx, &ssm.PutParameterInput{Name: aws.String("/app/feature-flag"), Value: aws.String("off"), Overwrite: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	if _, err := params.PutParameter(ctx, &ssm.PutParameterInput{Name: aws.String("/app/extra"), Value: aws.String("x"), Type: ssmtypes.ParameterTypeString}); err != nil {
		t.Fatal(err)
	}

	srv.Reset()

	got, err := secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db/password")})
	if err != nil || *got.SecretString != "hunter2" {
		t.Fatalf("secret after Reset = %+v, %v", got, err)
	}
	var notFound *smtypes.ResourceNotFoundException
	if _, err := secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("extra")}); !errors.As(err, &notFound) {
		t.Fatalf("a secret made in the test survived Reset: %v", err)
	}
	flag, err := params.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/feature-flag")})
	if err != nil || *flag.Parameter.Value != "on" || flag.Parameter.Version != 1 {
		t.Fatalf("parameter after Reset = %+v, %v", flag, err)
	}
	var missing *ssmtypes.ParameterNotFound
	if _, err := params.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/extra")}); !errors.As(err, &missing) {
		t.Fatalf("a parameter made in the test survived Reset: %v", err)
	}
}

func TestSecretValueFileRelativeToTheManifest(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "token.txt"), []byte("from a file"), 0o600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "stratus.yaml")
	if err := os.WriteFile(file, []byte("secretsManager:\n  secrets:\n    - name: api/token\n      valueFile: token.txt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := stratustest.Start(t, stratustest.WithManifestFile(file))
	secrets, _ := configClients(srv)
	got, err := secrets.GetSecretValue(t.Context(), &secretsmanager.GetSecretValueInput{SecretId: aws.String("api/token")})
	if err != nil || *got.SecretString != "from a file" {
		t.Fatalf("GetSecretValue = %+v, %v", got, err)
	}
}

func TestSecretsAndParametersThroughTheGateway(t *testing.T) {
	// Both services, and the others beside them, answer on the one endpoint.
	srv := stratustest.Start(t, stratustest.WithManifest(configManifest+"sqs:\n  queues:\n    - name: jobs\n"))
	secrets, params := configClients(srv)
	if _, err := newClient(srv).GetQueueUrl(t.Context(), &sqs.GetQueueUrlInput{QueueName: aws.String("jobs")}); err != nil {
		t.Fatalf("the SQS queue: %v", err)
	}
	if out, err := secrets.ListSecrets(t.Context(), &secretsmanager.ListSecretsInput{}); err != nil || len(out.SecretList) != 1 {
		t.Fatalf("ListSecrets = %+v, %v", out, err)
	}
	if out, err := params.DescribeParameters(t.Context(), &ssm.DescribeParametersInput{}); err != nil || len(out.Parameters) != 3 {
		t.Fatalf("DescribeParameters = %+v, %v", out, err)
	}
}
