package sts_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/iam"
	"github.com/stratus-emulator/stratus/internal/sts"
)

const trust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}]}`

type env struct {
	url   string
	clock *clock.Fake
	iam   *awsiam.Client
}

func newEnv(t *testing.T) env {
	t.Helper()
	identity := awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}
	c := clock.NewFake(time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC))
	identities := iam.New(identity, c)
	srv := httptest.NewServer(gateway.New(identities, sts.New(identity, c, identities)))
	t.Cleanup(srv.Close)
	e := env{url: srv.URL, clock: c}
	e.iam = awsiam.New(awsiam.Options{Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), Credentials: static("test")})
	return e
}

func static(key string) aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: key, SecretAccessKey: "test"}, nil
	})
}

func (e env) client(creds aws.CredentialsProvider) *awssts.Client {
	return awssts.New(awssts.Options{Region: awsapi.DefaultRegion, BaseEndpoint: aws.String(e.url), Credentials: creds})
}

func fromCredentials(c *types.Credentials) aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: aws.ToString(c.AccessKeyId), SecretAccessKey: aws.ToString(c.SecretAccessKey),
			SessionToken: aws.ToString(c.SessionToken)}, nil
	})
}

func (e env) createRole(t *testing.T, name string, maxSession int32) string {
	t.Helper()
	in := &awsiam.CreateRoleInput{RoleName: aws.String(name), AssumeRolePolicyDocument: aws.String(trust)}
	if maxSession > 0 {
		in.MaxSessionDuration = aws.Int32(maxSession)
	}
	out, err := e.iam.CreateRole(t.Context(), in)
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	return aws.ToString(out.Role.RoleId)
}

func wantCode(t *testing.T, err error, code, what string) {
	t.Helper()
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != code {
		t.Fatalf("%s: err = %v, want %s", what, err, code)
	}
}

func TestSDKGetCallerIdentityOfUnknownKeyIsRoot(t *testing.T) {
	e := newEnv(t)
	out, err := e.client(static("test")).GetCallerIdentity(t.Context(), &awssts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity: %v", err)
	}
	if aws.ToString(out.Account) != "000000000000" || aws.ToString(out.Arn) != "arn:aws:iam::000000000000:root" ||
		aws.ToString(out.UserId) != "000000000000" {
		t.Fatalf("identity = %+v", out)
	}
	info, err := e.client(static("test")).GetAccessKeyInfo(t.Context(), &awssts.GetAccessKeyInfoInput{AccessKeyId: aws.String("AKIAIOSFODNN7EXAMPLE")})
	if err != nil || aws.ToString(info.Account) != "000000000000" {
		t.Fatalf("GetAccessKeyInfo = %+v, %v", info, err)
	}
}

func TestSDKAssumeRoleAnswersTheAssumedRole(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	roleID := e.createRole(t, "billing-worker", 0)
	out, err := e.client(static("test")).AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/billing-worker"), RoleSessionName: aws.String("job-42"),
		DurationSeconds: aws.Int32(900),
	})
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	c := out.Credentials
	if id := aws.ToString(c.AccessKeyId); len(id) != 20 || !strings.HasPrefix(id, "ASIA") {
		t.Fatalf("AccessKeyId = %s", id)
	}
	if aws.ToString(c.SessionToken) == "" || len(aws.ToString(c.SecretAccessKey)) != 40 {
		t.Fatalf("credentials = %+v", c)
	}
	if !c.Expiration.Equal(e.clock.Now().Add(15 * time.Minute)) {
		t.Fatalf("Expiration = %v", c.Expiration)
	}
	wantARN := "arn:aws:sts::000000000000:assumed-role/billing-worker/job-42"
	if aws.ToString(out.AssumedRoleUser.Arn) != wantARN || aws.ToString(out.AssumedRoleUser.AssumedRoleId) != roleID+":job-42" {
		t.Fatalf("AssumedRoleUser = %+v", out.AssumedRoleUser)
	}

	me, err := e.client(fromCredentials(c)).GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	if err != nil {
		t.Fatalf("GetCallerIdentity: %v", err)
	}
	if aws.ToString(me.Arn) != wantARN || aws.ToString(me.UserId) != roleID+":job-42" {
		t.Fatalf("identity = %+v", me)
	}

	// Role chaining is limited to an hour.
	_, err = e.client(fromCredentials(c)).AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/billing-worker"), RoleSessionName: aws.String("again"),
		DurationSeconds: aws.Int32(7200),
	})
	wantCode(t, err, "ValidationError", "a chained session of 2 hours")
	_, err = e.client(fromCredentials(c)).GetSessionToken(ctx, &awssts.GetSessionTokenInput{})
	wantCode(t, err, "AccessDenied", "GetSessionToken with session credentials")

	e.clock.Advance(16 * time.Minute)
	_, err = e.client(fromCredentials(c)).GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	var expired *types.ExpiredTokenException
	if !errors.As(err, &expired) {
		t.Fatalf("GetCallerIdentity after expiry: err = %v, want ExpiredTokenException", err)
	}
}

func TestSDKAssumeRoleValidation(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createRole(t, "short", 3600)
	client := e.client(static("test"))
	_, err := client.AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/short"), RoleSessionName: aws.String("s1"), DurationSeconds: aws.Int32(7200),
	})
	wantCode(t, err, "ValidationError", "a duration over the role's maximum")
	_, err = client.AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/short"), RoleSessionName: aws.String("bad name!"),
	})
	wantCode(t, err, "ValidationError", "an invalid session name")
	_, err = client.AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/short"), RoleSessionName: aws.String("s1"), Policy: aws.String("{nope"),
	})
	var malformed *types.MalformedPolicyDocumentException
	if !errors.As(err, &malformed) {
		t.Fatalf("a malformed session policy: err = %v", err)
	}
	// A role of another account, or one not declared, can still be assumed:
	// nothing is enforced.
	out, err := client.AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String("arn:aws:iam::123456789012:role/ops/deployer"), RoleSessionName: aws.String("ci"),
		Policy: aws.String(trust),
	})
	if err != nil {
		t.Fatalf("AssumeRole of an undeclared role: %v", err)
	}
	if aws.ToString(out.AssumedRoleUser.Arn) != "arn:aws:sts::123456789012:assumed-role/deployer/ci" || out.PackedPolicySize == nil {
		t.Fatalf("result = %+v", out)
	}
}

func jwt(claims string) string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"RS256"}`)) + "." + enc([]byte(claims)) + ".c2ln"
}

func TestSDKAssumeRoleWithWebIdentityIsUnsigned(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createRole(t, "gha", 0)
	// No credentials at all: the SDK sends this operation unsigned.
	client := awssts.New(awssts.Options{Region: awsapi.DefaultRegion, BaseEndpoint: aws.String(e.url)})
	out, err := client.AssumeRoleWithWebIdentity(ctx, &awssts.AssumeRoleWithWebIdentityInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/gha"), RoleSessionName: aws.String("run-7"),
		WebIdentityToken: aws.String(jwt(`{"sub":"repo:acme/app:ref:refs/heads/main","aud":["sts.amazonaws.com"],"iss":"https://token.actions.githubusercontent.com"}`)),
	})
	if err != nil {
		t.Fatalf("AssumeRoleWithWebIdentity: %v", err)
	}
	if aws.ToString(out.SubjectFromWebIdentityToken) != "repo:acme/app:ref:refs/heads/main" ||
		aws.ToString(out.Audience) != "sts.amazonaws.com" || aws.ToString(out.Provider) != "token.actions.githubusercontent.com" {
		t.Fatalf("result = %+v", out)
	}
	me, err := e.client(fromCredentials(out.Credentials)).GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(me.Arn) != "arn:aws:sts::000000000000:assumed-role/gha/run-7" {
		t.Fatalf("GetCallerIdentity = %+v, %v", me, err)
	}
	_, err = client.AssumeRoleWithWebIdentity(ctx, &awssts.AssumeRoleWithWebIdentityInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/gha"), RoleSessionName: aws.String("run-7"),
		WebIdentityToken: aws.String("not-a-jwt"),
	})
	var invalid *types.InvalidIdentityTokenException
	if !errors.As(err, &invalid) {
		t.Fatalf("a token that is not a JWT: err = %v", err)
	}
}

func TestSDKAssumeRoleWithSAML(t *testing.T) {
	e := newEnv(t)
	assertion := `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion">
<saml:Issuer>https://idp.example.com</saml:Issuer>
<saml:Assertion><saml:Issuer>https://idp.example.com</saml:Issuer>
<saml:Subject><saml:NameID Format="urn:oasis:names:tc:SAML:2.0:nameid-format:persistent">alice</saml:NameID>
<saml:SubjectConfirmation><saml:SubjectConfirmationData Recipient="https://signin.aws.amazon.com/saml"/></saml:SubjectConfirmation></saml:Subject>
<saml:AttributeStatement><saml:Attribute Name="https://aws.amazon.com/SAML/Attributes/RoleSessionName"><saml:AttributeValue>alice@example.com</saml:AttributeValue></saml:Attribute></saml:AttributeStatement>
</saml:Assertion></samlp:Response>`
	client := awssts.New(awssts.Options{Region: awsapi.DefaultRegion, BaseEndpoint: aws.String(e.url)})
	out, err := client.AssumeRoleWithSAML(t.Context(), &awssts.AssumeRoleWithSAMLInput{
		RoleArn: aws.String("arn:aws:iam::000000000000:role/admins"), PrincipalArn: aws.String("arn:aws:iam::000000000000:saml-provider/okta"),
		SAMLAssertion: aws.String(base64.StdEncoding.EncodeToString([]byte(assertion))),
	})
	if err != nil {
		t.Fatalf("AssumeRoleWithSAML: %v", err)
	}
	if aws.ToString(out.Subject) != "alice" || aws.ToString(out.SubjectType) != "persistent" || aws.ToString(out.Issuer) != "https://idp.example.com" ||
		aws.ToString(out.Audience) != "https://signin.aws.amazon.com/saml" || aws.ToString(out.NameQualifier) == "" ||
		aws.ToString(out.AssumedRoleUser.Arn) != "arn:aws:sts::000000000000:assumed-role/admins/alice@example.com" {
		t.Fatalf("result = %+v", out)
	}
}

func TestSDKSessionAndFederationTokens(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	user, err := e.iam.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("ci")})
	if err != nil {
		t.Fatal(err)
	}
	key, err := e.iam.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("ci")})
	if err != nil {
		t.Fatal(err)
	}
	asCI := e.client(static(aws.ToString(key.AccessKey.AccessKeyId)))
	me, err := asCI.GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(me.Arn) != "arn:aws:iam::000000000000:user/ci" || aws.ToString(me.UserId) != aws.ToString(user.User.UserId) {
		t.Fatalf("GetCallerIdentity as the user = %+v, %v", me, err)
	}
	session, err := asCI.GetSessionToken(ctx, &awssts.GetSessionTokenInput{})
	if err != nil {
		t.Fatalf("GetSessionToken: %v", err)
	}
	if !session.Credentials.Expiration.Equal(e.clock.Now().Add(12 * time.Hour)) {
		t.Fatalf("Expiration = %v", session.Credentials.Expiration)
	}
	me, err = e.client(fromCredentials(session.Credentials)).GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	if err != nil || aws.ToString(me.Arn) != "arn:aws:iam::000000000000:user/ci" {
		t.Fatalf("GetCallerIdentity with a session token = %+v, %v", me, err)
	}
	fed, err := asCI.GetFederationToken(ctx, &awssts.GetFederationTokenInput{Name: aws.String("bob")})
	if err != nil || aws.ToString(fed.FederatedUser.Arn) != "arn:aws:sts::000000000000:federated-user/bob" {
		t.Fatalf("GetFederationToken = %+v, %v", fed, err)
	}

	if _, err := e.iam.UpdateAccessKey(ctx, &awsiam.UpdateAccessKeyInput{UserName: aws.String("ci"),
		AccessKeyId: key.AccessKey.AccessKeyId, Status: "Inactive"}); err != nil {
		t.Fatal(err)
	}
	_, err = asCI.GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{})
	wantCode(t, err, "InvalidClientTokenId", "an inactive key")
}
