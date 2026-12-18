package stratustest_test

import (
	"encoding/base64"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscreds "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/stratus-emulator/stratus/stratustest"
)

const iamManifest = `
sqs:
  queues:
    - name: invoices
iam:
  policies:
    - name: read-orders
      document:
        Version: "2012-10-17"
        Statement:
          - {Effect: Allow, Action: "dynamodb:GetItem", Resource: "*"}
  roles:
    - name: billing-worker
      assumeRolePolicy: '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}'
      policies:
        - name: send-invoices
          document:
            Statement: [{Effect: Allow, Action: "sqs:SendMessage", Resource: "*"}]
      managedPolicies:
        - read-orders
        - arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
  users:
    - name: ci
`

func iamClient(srv *stratustest.Server) *iam.Client {
	return iam.New(iam.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(srv.URL),
		Credentials: awscreds.NewStaticCredentialsProvider("test", "test", ""),
	})
}

func stsClient(srv *stratustest.Server, creds aws.CredentialsProvider) *sts.Client {
	return sts.New(sts.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds})
}

func TestSDKAssumeRoleProvider(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(iamManifest))
	ctx := t.Context()
	base := awscreds.NewStaticCredentialsProvider("test", "test", "")
	roleARN := "arn:aws:iam::" + stratustest.Account + ":role/billing-worker"
	provider := aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(stsClient(srv, base), roleARN,
		func(o *stscreds.AssumeRoleOptions) { o.RoleSessionName = "invoice-run" }))

	// A client of another service signs with the assumed role's credentials.
	queues := sqs.New(sqs.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: provider})
	if _, err := queues.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("invoices")}); err != nil {
		t.Fatalf("GetQueueUrl with assumed-role credentials: %v", err)
	}
	creds, err := provider.Retrieve(ctx)
	if err != nil || creds.SessionToken == "" || !creds.CanExpire {
		t.Fatalf("Retrieve = %+v, %v", creds, err)
	}

	me, err := stsClient(srv, provider).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity: %v", err)
	}
	if aws.ToString(me.Arn) != "arn:aws:sts::000000000000:assumed-role/billing-worker/invoice-run" {
		t.Fatalf("Arn = %s", aws.ToString(me.Arn))
	}
	other, err := stsClient(srv, base).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(other.Arn) != "arn:aws:iam::000000000000:root" {
		t.Fatalf("GetCallerIdentity with static keys = %+v, %v", other, err)
	}
}

func TestSDKIAMManifestAndReset(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(iamManifest))
	ctx := t.Context()
	client := iamClient(srv)

	attached, err := client.ListAttachedRolePolicies(ctx, &iam.ListAttachedRolePoliciesInput{RoleName: aws.String("billing-worker")})
	if err != nil || len(attached.AttachedPolicies) != 2 {
		t.Fatalf("ListAttachedRolePolicies = %+v, %v", attached, err)
	}
	inline, err := client.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: aws.String("billing-worker"), PolicyName: aws.String("send-invoices")})
	if err != nil {
		t.Fatalf("GetRolePolicy: %v", err)
	}
	if doc, _ := url.QueryUnescape(aws.ToString(inline.PolicyDocument)); doc != `{"Statement":[{"Action":"sqs:SendMessage","Effect":"Allow","Resource":"*"}]}` {
		t.Fatalf("PolicyDocument = %s", doc)
	}
	if _, err := client.GetUser(ctx, &iam.GetUserInput{UserName: aws.String("ci")}); err != nil {
		t.Fatalf("GetUser: %v", err)
	}

	if _, err := client.CreateRole(ctx, &iam.CreateRoleInput{RoleName: aws.String("scratch"),
		AssumeRolePolicyDocument: aws.String(`{"Statement":[{"Effect":"Allow"}]}`)}); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if _, err := client.DetachRolePolicy(ctx, &iam.DetachRolePolicyInput{RoleName: aws.String("billing-worker"),
		PolicyArn: aws.String("arn:aws:iam::000000000000:policy/read-orders")}); err != nil {
		t.Fatalf("DetachRolePolicy: %v", err)
	}
	srv.Reset()
	_, err = client.GetRole(ctx, &iam.GetRoleInput{RoleName: aws.String("scratch")})
	var missing *iamtypes.NoSuchEntityException
	if !errors.As(err, &missing) {
		t.Fatalf("GetRole after reset: err = %v, want NoSuchEntityException", err)
	}
	attached, err = client.ListAttachedRolePolicies(ctx, &iam.ListAttachedRolePoliciesInput{RoleName: aws.String("billing-worker")})
	if err != nil || len(attached.AttachedPolicies) != 2 {
		t.Fatalf("ListAttachedRolePolicies after reset = %+v, %v", attached, err)
	}
}

func TestSDKIAMManifestFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("trust.json", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`)
	write("billing-worker.json", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:*","Resource":"*"}]}`)
	write("manifest.yaml", `
iam:
  roles:
    - name: billing-worker
      assumeRolePolicy: trust.json
      policies: [billing-worker.json]
`)
	srv := stratustest.Start(t, stratustest.WithManifestFile(filepath.Join(dir, "manifest.yaml")))
	client := iamClient(srv)
	names, err := client.ListRolePolicies(t.Context(), &iam.ListRolePoliciesInput{RoleName: aws.String("billing-worker")})
	if err != nil || len(names.PolicyNames) != 1 || names.PolicyNames[0] != "billing-worker" {
		t.Fatalf("ListRolePolicies = %+v, %v", names, err)
	}
}

func TestSDKWebIdentityThroughTheGateway(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(iamManifest))
	// No credentials: the request is unsigned, and is not taken for S3.
	client := sts.New(sts.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL)})
	enc := base64.RawURLEncoding.EncodeToString
	token := enc([]byte(`{"alg":"none"}`)) + "." + enc([]byte(`{"sub":"system:serviceaccount:default:app","aud":"sts.amazonaws.com","iss":"https://oidc.eks.example.com/id/ABC"}`)) + ".x"
	out, err := client.AssumeRoleWithWebIdentity(t.Context(), &sts.AssumeRoleWithWebIdentityInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/billing-worker"), RoleSessionName: aws.String("pod"),
		WebIdentityToken: aws.String(token),
	})
	if err != nil {
		t.Fatalf("AssumeRoleWithWebIdentity: %v", err)
	}
	if aws.ToString(out.Provider) != "oidc.eks.example.com/id/ABC" || aws.ToString(out.SubjectFromWebIdentityToken) != "system:serviceaccount:default:app" {
		t.Fatalf("result = %+v", out)
	}
}
