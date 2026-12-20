package secretsmanager_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/secretsmanager"
)

var start = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

type env struct {
	client *sdk.Client
	svc    *secretsmanager.Service
	clock  *clock.Fake
	url    string
}

func newEnv(t *testing.T) *env {
	t.Helper()
	clk := clock.NewFake(start)
	svc := secretsmanager.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clk)
	srv := httptest.NewServer(gateway.New(svc))
	t.Cleanup(srv.Close)
	client := sdk.New(sdk.Options{
		Region:       awsapi.DefaultRegion,
		BaseEndpoint: aws.String(srv.URL),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	return &env{client: client, svc: svc, clock: clk, url: srv.URL}
}

func (e *env) create(t *testing.T, name, value string) *sdk.CreateSecretOutput {
	t.Helper()
	out, err := e.client.CreateSecret(t.Context(), &sdk.CreateSecretInput{Name: aws.String(name), SecretString: aws.String(value)})
	if err != nil {
		t.Fatalf("CreateSecret(%s): %v", name, err)
	}
	return out
}

func (e *env) value(t *testing.T, id string) *sdk.GetSecretValueOutput {
	t.Helper()
	out, err := e.client.GetSecretValue(t.Context(), &sdk.GetSecretValueInput{SecretId: aws.String(id)})
	if err != nil {
		t.Fatalf("GetSecretValue(%s): %v", id, err)
	}
	return out
}

// code is the error code of an API error, for the errors the SDK has no type for.
func code(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func TestSDKCreateAndGet(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out := e.create(t, "db/password", "hunter2")
	arnPattern := regexp.MustCompile(`^arn:aws:secretsmanager:eu-central-1:000000000000:secret:db/password-[A-Za-z0-9]{6}$`)
	if !arnPattern.MatchString(*out.ARN) || *out.Name != "db/password" || out.VersionId == nil {
		t.Fatalf("CreateSecret = %+v", out)
	}

	for _, id := range []string{
		"db/password",
		*out.ARN,
		strings.TrimSuffix(*out.ARN, (*out.ARN)[len(*out.ARN)-7:]), // the ARN without its suffix
	} {
		got := e.value(t, id)
		if *got.SecretString != "hunter2" || *got.ARN != *out.ARN || *got.VersionId != *out.VersionId ||
			len(got.VersionStages) != 1 || got.VersionStages[0] != "AWSCURRENT" || !got.CreatedDate.Equal(start) {
			t.Fatalf("GetSecretValue(%s) = %+v", id, got)
		}
	}

	_, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("db/password"), SecretString: aws.String("x")})
	var exists *types.ResourceExistsException
	if !errors.As(err, &exists) {
		t.Fatalf("a second CreateSecret = %v, want ResourceExistsException", err)
	}

	_, err = e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("missing")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("GetSecretValue(missing) = %v, want ResourceNotFoundException", err)
	}
	_, err = e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String(strings.Replace(*out.ARN, "-", "-x", 1))})
	if !errors.As(err, &notFound) {
		t.Fatalf("GetSecretValue(unknown ARN) = %v, want ResourceNotFoundException", err)
	}
	_, err = e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("db/password"), VersionStage: aws.String("NOPE")})
	if !errors.As(err, &notFound) {
		t.Fatalf("GetSecretValue(unknown stage) = %v, want ResourceNotFoundException", err)
	}
	_, err = e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("db/password"), VersionId: aws.String(strings.Repeat("a", 32))})
	if !errors.As(err, &notFound) {
		t.Fatalf("GetSecretValue(unknown version) = %v, want ResourceNotFoundException", err)
	}

	var invalid *types.InvalidParameterException
	_, err = e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("bad name"), SecretString: aws.String("x")})
	if !errors.As(err, &invalid) {
		t.Fatalf("CreateSecret(bad name) = %v, want InvalidParameterException", err)
	}
	_, err = e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("both"), SecretString: aws.String("x"), SecretBinary: []byte("y")})
	if !errors.As(err, &invalid) {
		t.Fatalf("CreateSecret(both) = %v, want InvalidParameterException", err)
	}
	if _, err = e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("empty-value"), SecretString: aws.String("")}); code(err) != "ValidationException" {
		t.Fatalf("CreateSecret(empty) = %v, want ValidationException", err)
	}
}

func TestSDKBinaryAndNoValue(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	blob := []byte{0, 1, 2, 0xff}
	if _, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("blob"), SecretBinary: blob}); err != nil {
		t.Fatal(err)
	}
	got := e.value(t, "blob")
	if !bytes.Equal(got.SecretBinary, blob) || got.SecretString != nil {
		t.Fatalf("GetSecretValue = %+v", got)
	}

	// A secret may be created with no value; it has no AWSCURRENT version yet.
	out, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("later")})
	if err != nil || out.VersionId != nil {
		t.Fatalf("CreateSecret(no value) = %+v, %v", out, err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("later")}); !errors.As(err, &notFound) {
		t.Fatalf("GetSecretValue(no value) = %v, want ResourceNotFoundException", err)
	}
	if _, err := e.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{SecretId: aws.String("later"), SecretString: aws.String("now")}); err != nil {
		t.Fatal(err)
	}
	if got := e.value(t, "later"); *got.SecretString != "now" {
		t.Fatalf("value = %v", got.SecretString)
	}
}

func TestSDKCreateIsIdempotentWithTheSameToken(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	token := strings.Repeat("t", 32)
	in := &sdk.CreateSecretInput{Name: aws.String("once"), SecretString: aws.String("v"), ClientRequestToken: aws.String(token)}
	first, err := e.client.CreateSecret(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.client.CreateSecret(ctx, in)
	if err != nil || *second.ARN != *first.ARN || *second.VersionId != token {
		t.Fatalf("retry = %+v, %v", second, err)
	}
	in.SecretString = aws.String("other")
	var exists *types.ResourceExistsException
	if _, err := e.client.CreateSecret(ctx, in); !errors.As(err, &exists) {
		t.Fatalf("a create with another value = %v, want ResourceExistsException", err)
	}
	if _, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("short"), ClientRequestToken: aws.String("short")}); code(err) != "ValidationException" {
		t.Fatalf("a short token = %v, want ValidationException", err)
	}
}

func TestSDKVersionsAndStages(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	first := e.create(t, "app", "v1")
	e.clock.Advance(time.Minute)
	second, err := e.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{SecretId: aws.String("app"), SecretString: aws.String("v2")})
	if err != nil {
		t.Fatal(err)
	}
	if len(second.VersionStages) != 1 || second.VersionStages[0] != "AWSCURRENT" || *second.VersionId == *first.VersionId {
		t.Fatalf("PutSecretValue = %+v", second)
	}
	if got := e.value(t, "app"); *got.SecretString != "v2" {
		t.Fatalf("current = %v", *got.SecretString)
	}
	prev, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("app"), VersionStage: aws.String("AWSPREVIOUS")})
	if err != nil || *prev.SecretString != "v1" || *prev.VersionId != *first.VersionId {
		t.Fatalf("AWSPREVIOUS = %+v, %v", prev, err)
	}
	byID, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("app"), VersionId: first.VersionId})
	if err != nil || *byID.SecretString != "v1" {
		t.Fatalf("by VersionId = %+v, %v", byID, err)
	}

	// A third version pushes the first out of AWSPREVIOUS: it keeps no stage.
	if _, err := e.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{SecretId: aws.String("app"), SecretString: aws.String("v3")}); err != nil {
		t.Fatal(err)
	}
	list, err := e.client.ListSecretVersionIds(ctx, &sdk.ListSecretVersionIdsInput{SecretId: aws.String("app")})
	if err != nil || len(list.Versions) != 2 || *list.Name != "app" {
		t.Fatalf("ListSecretVersionIds = %+v, %v", list, err)
	}
	all, err := e.client.ListSecretVersionIds(ctx, &sdk.ListSecretVersionIdsInput{SecretId: aws.String("app"), IncludeDeprecated: aws.Bool(true)})
	if err != nil || len(all.Versions) != 3 {
		t.Fatalf("ListSecretVersionIds(deprecated) = %+v, %v", all, err)
	}
	if *all.Versions[0].VersionId != *first.VersionId || len(all.Versions[0].VersionStages) != 0 {
		t.Fatalf("oldest version = %+v", all.Versions[0])
	}
	page, err := e.client.ListSecretVersionIds(ctx, &sdk.ListSecretVersionIdsInput{SecretId: aws.String("app"), IncludeDeprecated: aws.Bool(true), MaxResults: aws.Int32(2)})
	if err != nil || len(page.Versions) != 2 || page.NextToken == nil {
		t.Fatalf("page = %+v, %v", page, err)
	}
	rest, err := e.client.ListSecretVersionIds(ctx, &sdk.ListSecretVersionIdsInput{SecretId: aws.String("app"), IncludeDeprecated: aws.Bool(true), NextToken: page.NextToken})
	if err != nil || len(rest.Versions) != 1 || rest.NextToken != nil {
		t.Fatalf("rest = %+v, %v", rest, err)
	}
}

func TestSDKPutSecretValueIdempotencyAndStages(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.create(t, "app", "v1")
	token := strings.Repeat("a", 36)
	put := func(value string, stages ...string) (*sdk.PutSecretValueOutput, error) {
		return e.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{
			SecretId: aws.String("app"), SecretString: aws.String(value), ClientRequestToken: aws.String(token), VersionStages: stages,
		})
	}
	// A version with its own label does not take AWSCURRENT.
	pending, err := put("v2", "STAGING")
	if err != nil || *pending.VersionId != token || len(pending.VersionStages) != 1 || pending.VersionStages[0] != "STAGING" {
		t.Fatalf("put STAGING = %+v, %v", pending, err)
	}
	if got := e.value(t, "app"); *got.SecretString != "v1" {
		t.Fatalf("current = %s, want v1", *got.SecretString)
	}
	// The same token and value is a retry.
	again, err := put("v2", "STAGING")
	if err != nil || *again.VersionId != token {
		t.Fatalf("retry = %+v, %v", again, err)
	}
	var exists *types.ResourceExistsException
	if _, err := put("different"); !errors.As(err, &exists) {
		t.Fatalf("the token reused for another value = %v, want ResourceExistsException", err)
	}

	// Promote it: move AWSCURRENT to the pending version.
	cur := e.value(t, "app")
	var invalid *types.InvalidParameterException
	if _, err := e.client.UpdateSecretVersionStage(ctx, &sdk.UpdateSecretVersionStageInput{
		SecretId: aws.String("app"), VersionStage: aws.String("AWSCURRENT"), MoveToVersionId: aws.String(token),
	}); !errors.As(err, &invalid) {
		t.Fatalf("moving a stage without RemoveFromVersionId = %v, want InvalidParameterException", err)
	}
	if _, err := e.client.UpdateSecretVersionStage(ctx, &sdk.UpdateSecretVersionStageInput{
		SecretId: aws.String("app"), VersionStage: aws.String("AWSCURRENT"), MoveToVersionId: aws.String(token), RemoveFromVersionId: cur.VersionId,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateSecretVersionStage(ctx, &sdk.UpdateSecretVersionStageInput{
		SecretId: aws.String("app"), VersionStage: aws.String("STAGING"), RemoveFromVersionId: aws.String(token),
	}); err != nil {
		t.Fatal(err)
	}
	if got := e.value(t, "app"); *got.SecretString != "v2" || len(got.VersionStages) != 1 {
		t.Fatalf("after promotion = %+v", got)
	}
	prev, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("app"), VersionStage: aws.String("AWSPREVIOUS")})
	if err != nil || *prev.SecretString != "v1" {
		t.Fatalf("AWSPREVIOUS = %+v, %v", prev, err)
	}
	if _, err := e.client.UpdateSecretVersionStage(ctx, &sdk.UpdateSecretVersionStageInput{
		SecretId: aws.String("app"), VersionStage: aws.String("GONE"), RemoveFromVersionId: aws.String(token),
	}); !errors.As(err, &invalid) {
		t.Fatalf("removing a stage the version lacks = %v, want InvalidParameterException", err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.UpdateSecretVersionStage(ctx, &sdk.UpdateSecretVersionStageInput{
		SecretId: aws.String("app"), VersionStage: aws.String("X"), MoveToVersionId: aws.String(strings.Repeat("z", 32)),
	}); !errors.As(err, &notFound) {
		t.Fatalf("moving to an unknown version = %v, want ResourceNotFoundException", err)
	}
	var req *types.InvalidRequestException
	if _, err := e.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{SecretId: aws.String("app")}); !errors.As(err, &req) {
		t.Fatalf("PutSecretValue without a value = %v, want InvalidRequestException", err)
	}
}

func TestSDKUpdateAndDescribe(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{
		Name: aws.String("svc"), SecretString: aws.String("a"), Description: aws.String("first"),
		Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(48 * time.Hour)
	upd, err := e.client.UpdateSecret(ctx, &sdk.UpdateSecretInput{
		SecretId: aws.String("svc"), SecretString: aws.String("b"), Description: aws.String("second"), KmsKeyId: aws.String("alias/mine"),
	})
	if err != nil || upd.VersionId == nil || *upd.VersionId == *created.VersionId {
		t.Fatalf("UpdateSecret = %+v, %v", upd, err)
	}
	// Only the description: no new version.
	meta, err := e.client.UpdateSecret(ctx, &sdk.UpdateSecretInput{SecretId: aws.String("svc"), Description: aws.String("third")})
	if err != nil || meta.VersionId != nil {
		t.Fatalf("UpdateSecret(description) = %+v, %v", meta, err)
	}
	if _, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("svc")}); err != nil {
		t.Fatal(err)
	}
	d, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("svc")})
	if err != nil {
		t.Fatal(err)
	}
	if *d.Description != "third" || *d.KmsKeyId != "alias/mine" || *d.ARN != *created.ARN || !d.CreatedDate.Equal(start) ||
		!d.LastChangedDate.Equal(start.Add(48*time.Hour)) || d.DeletedDate != nil || d.RotationEnabled != nil ||
		len(d.Tags) != 1 || *d.Tags[0].Key != "env" || len(d.VersionIdsToStages) != 2 {
		t.Fatalf("DescribeSecret = %+v", d)
	}
	wantDay := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	if d.LastAccessedDate == nil || !d.LastAccessedDate.Equal(wantDay) {
		t.Fatalf("LastAccessedDate = %v, want %v", d.LastAccessedDate, wantDay)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("nope")}); !errors.As(err, &notFound) {
		t.Fatalf("DescribeSecret(nope) = %v", err)
	}
}

func TestSDKListSecrets(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, n := range []string{"prod/db", "prod/api", "dev/db", "other"} {
		_, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{
			Name: aws.String(n), SecretString: aws.String("x"), Description: aws.String("the " + n + " secret"),
			Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String(strings.SplitN(n, "/", 2)[0])}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	names := func(in *sdk.ListSecretsInput) []string {
		t.Helper()
		var out []string
		for {
			page, err := e.client.ListSecrets(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range page.SecretList {
				out = append(out, *s.Name)
			}
			if page.NextToken == nil {
				return out
			}
			in.NextToken = page.NextToken
		}
	}
	eq := func(got []string, want ...string) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	eq(names(&sdk.ListSecretsInput{}), "dev/db", "other", "prod/api", "prod/db")
	eq(names(&sdk.ListSecretsInput{SortOrder: types.SortOrderTypeDesc, MaxResults: aws.Int32(3)}), "prod/db", "prod/api", "other", "dev/db")
	eq(names(&sdk.ListSecretsInput{MaxResults: aws.Int32(1)}), "dev/db", "other", "prod/api", "prod/db")
	eq(names(&sdk.ListSecretsInput{Filters: []types.Filter{{Key: types.FilterNameStringTypeName, Values: []string{"prod"}}}}), "prod/api", "prod/db")
	eq(names(&sdk.ListSecretsInput{Filters: []types.Filter{{Key: types.FilterNameStringTypeName, Values: []string{"!prod"}}}}), "dev/db", "other")
	eq(names(&sdk.ListSecretsInput{Filters: []types.Filter{
		{Key: types.FilterNameStringTypeName, Values: []string{"prod", "other"}},
		{Key: types.FilterNameStringTypeTagKey, Values: []string{"team"}},
		{Key: types.FilterNameStringTypeTagValue, Values: []string{"prod"}},
	}}), "prod/api", "prod/db")
	eq(names(&sdk.ListSecretsInput{Filters: []types.Filter{{Key: types.FilterNameStringTypeDescription, Values: []string{"the dev"}}}}), "dev/db")
	eq(names(&sdk.ListSecretsInput{Filters: []types.Filter{{Key: types.FilterNameStringTypeAll, Values: []string{"PROD api"}}}}), "prod/api")

	var invalid *types.InvalidParameterException
	if _, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{Filters: []types.Filter{{Key: "bogus", Values: []string{"x"}}}}); !errors.As(err, &invalid) {
		t.Fatalf("a bad filter key = %v, want InvalidParameterException", err)
	}
	var token *types.InvalidNextTokenException
	if _, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{NextToken: aws.String("!!")}); !errors.As(err, &token) {
		t.Fatalf("a bad token = %v, want InvalidNextTokenException", err)
	}
}

func TestSDKDeleteAndRestore(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.create(t, "doomed", "x")
	var invalid *types.InvalidParameterException
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed"), RecoveryWindowInDays: aws.Int64(3)}); !errors.As(err, &invalid) {
		t.Fatalf("a 3-day window = %v, want InvalidParameterException", err)
	}
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed"), RecoveryWindowInDays: aws.Int64(7), ForceDeleteWithoutRecovery: aws.Bool(true)}); !errors.As(err, &invalid) {
		t.Fatalf("a window with force = %v, want InvalidParameterException", err)
	}
	del, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed"), RecoveryWindowInDays: aws.Int64(7)})
	if err != nil || !del.DeletionDate.Equal(start.Add(7*24*time.Hour)) {
		t.Fatalf("DeleteSecret = %+v, %v", del, err)
	}

	var req *types.InvalidRequestException
	if _, err := e.client.GetSecretValue(ctx, &sdk.GetSecretValueInput{SecretId: aws.String("doomed")}); !errors.As(err, &req) {
		t.Fatalf("GetSecretValue(deleted) = %v, want InvalidRequestException", err)
	}
	if _, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String("doomed"), SecretString: aws.String("y")}); !errors.As(err, &req) {
		t.Fatalf("CreateSecret(over a deleted one) = %v, want InvalidRequestException", err)
	}
	d, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("doomed")})
	if err != nil || d.DeletedDate == nil {
		t.Fatalf("DescribeSecret(deleted) = %+v, %v", d, err)
	}
	if l, _ := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{}); len(l.SecretList) != 0 {
		t.Fatalf("ListSecrets shows a deleted secret: %+v", l.SecretList)
	}
	if l, _ := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{IncludePlannedDeletion: aws.Bool(true)}); len(l.SecretList) != 1 {
		t.Fatalf("ListSecrets(IncludePlannedDeletion) = %+v", l.SecretList)
	}

	if _, err := e.client.RestoreSecret(ctx, &sdk.RestoreSecretInput{SecretId: aws.String("doomed")}); err != nil {
		t.Fatal(err)
	}
	if got := e.value(t, "doomed"); *got.SecretString != "x" {
		t.Fatalf("restored value = %v", *got.SecretString)
	}

	// The recovery window ends: the secret is gone for good.
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed"), RecoveryWindowInDays: aws.Int64(7)}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(7*24*time.Hour + time.Second)
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("doomed")}); !errors.As(err, &notFound) {
		t.Fatalf("DescribeSecret(after the window) = %v, want ResourceNotFoundException", err)
	}
	e.create(t, "doomed", "new")

	force, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed"), ForceDeleteWithoutRecovery: aws.Bool(true)})
	if err != nil || !force.DeletionDate.Equal(e.clock.Now()) {
		t.Fatalf("forced DeleteSecret = %+v, %v", force, err)
	}
	if _, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("doomed")}); !errors.As(err, &notFound) {
		t.Fatalf("DescribeSecret(force deleted) = %v", err)
	}
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("doomed")}); !errors.As(err, &notFound) {
		t.Fatalf("DeleteSecret(missing) = %v", err)
	}
}

func TestSDKBatchGetSecretValue(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, n := range []string{"b/one", "b/two", "c/three"} {
		e.create(t, n, "v-"+n)
	}
	out, err := e.client.BatchGetSecretValue(ctx, &sdk.BatchGetSecretValueInput{SecretIdList: []string{"b/one", "missing", "c/three"}})
	if err != nil || len(out.SecretValues) != 2 || len(out.Errors) != 1 {
		t.Fatalf("BatchGetSecretValue = %+v, %v", out, err)
	}
	if *out.Errors[0].SecretId != "missing" || *out.Errors[0].ErrorCode != "ResourceNotFoundException" {
		t.Fatalf("error = %+v", out.Errors[0])
	}
	if *out.SecretValues[0].SecretString != "v-b/one" {
		t.Fatalf("value = %+v", out.SecretValues[0])
	}

	var got []string
	in := &sdk.BatchGetSecretValueInput{
		Filters:    []types.Filter{{Key: types.FilterNameStringTypeName, Values: []string{"b/"}}},
		MaxResults: aws.Int32(1),
	}
	for {
		page, err := e.client.BatchGetSecretValue(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range page.SecretValues {
			got = append(got, *v.Name)
		}
		if page.NextToken == nil {
			break
		}
		in.NextToken = page.NextToken
	}
	if fmt.Sprint(got) != "[b/one b/two]" {
		t.Fatalf("filtered batch = %v", got)
	}
	var invalid *types.InvalidParameterException
	if _, err := e.client.BatchGetSecretValue(ctx, &sdk.BatchGetSecretValueInput{
		SecretIdList: []string{"a", "b"}, Filters: []types.Filter{{Key: types.FilterNameStringTypeName, Values: []string{"x"}}},
	}); !errors.As(err, &invalid) {
		t.Fatalf("both list and filters = %v, want InvalidParameterException", err)
	}
}

func TestSDKGetRandomPassword(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out, err := e.client.GetRandomPassword(ctx, &sdk.GetRandomPasswordInput{})
	if err != nil || len(*out.RandomPassword) != 32 {
		t.Fatalf("default = %+v, %v", out, err)
	}
	out, err = e.client.GetRandomPassword(ctx, &sdk.GetRandomPasswordInput{
		PasswordLength: aws.Int64(64), ExcludePunctuation: aws.Bool(true), ExcludeNumbers: aws.Bool(true), ExcludeCharacters: aws.String("aeiou"),
	})
	if err != nil || len(*out.RandomPassword) != 64 || regexp.MustCompile(`[^A-Za-z]|[aeiou]`).MatchString(*out.RandomPassword) {
		t.Fatalf("letters only = %+v, %v", out, err)
	}
	out, err = e.client.GetRandomPassword(ctx, &sdk.GetRandomPasswordInput{PasswordLength: aws.Int64(4)})
	if err != nil {
		t.Fatal(err)
	}
	for _, class := range []string{`[a-z]`, `[A-Z]`, `[0-9]`, `[^A-Za-z0-9 ]`} {
		if !regexp.MustCompile(class).MatchString(*out.RandomPassword) {
			t.Fatalf("%q lacks a character of %s", *out.RandomPassword, class)
		}
	}
	var invalid *types.InvalidParameterException
	for _, in := range []*sdk.GetRandomPasswordInput{
		{PasswordLength: aws.Int64(0)},
		{PasswordLength: aws.Int64(4097)},
		{ExcludeLowercase: aws.Bool(true), ExcludeUppercase: aws.Bool(true), ExcludeNumbers: aws.Bool(true), ExcludePunctuation: aws.Bool(true)},
		{PasswordLength: aws.Int64(2)},
	} {
		if _, err := e.client.GetRandomPassword(ctx, in); !errors.As(err, &invalid) {
			t.Fatalf("GetRandomPassword(%+v) = %v, want InvalidParameterException", in, err)
		}
	}
}

func TestSDKTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.create(t, "t", "x")
	if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("t"), Tags: []types.Tag{
		{Key: aws.String("b"), Value: aws.String("2")}, {Key: aws.String("a"), Value: aws.String("1")},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("t"), Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("one")}}}); err != nil {
		t.Fatal(err)
	}
	tags := func() string {
		d, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("t")})
		if err != nil {
			t.Fatal(err)
		}
		var s []string
		for _, tg := range d.Tags {
			s = append(s, *tg.Key+"="+*tg.Value)
		}
		return strings.Join(s, ",")
	}
	if got := tags(); got != "a=one,b=2" {
		t.Fatalf("tags = %s", got)
	}
	if _, err := e.client.UntagResource(ctx, &sdk.UntagResourceInput{SecretId: aws.String("t"), TagKeys: []string{"a", "zz"}}); err != nil {
		t.Fatal(err)
	}
	if got := tags(); got != "b=2" {
		t.Fatalf("tags = %s", got)
	}
	var invalid *types.InvalidParameterException
	if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("t"), Tags: []types.Tag{{Key: aws.String("aws:x"), Value: aws.String("1")}}}); !errors.As(err, &invalid) {
		t.Fatalf("a reserved prefix = %v, want InvalidParameterException", err)
	}
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("none"), Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("1")}}}); !errors.As(err, &notFound) {
		t.Fatalf("TagResource(missing) = %v", err)
	}
	var many []types.Tag
	for i := range 51 {
		many = append(many, types.Tag{Key: aws.String(fmt.Sprint("k", i)), Value: aws.String("v")})
	}
	var req *types.InvalidRequestException
	if _, err := e.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("t"), Tags: many}); !errors.As(err, &req) {
		t.Fatalf("51 tags = %v, want InvalidRequestException", err)
	}
}

func TestSDKResourcePolicy(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.create(t, "p", "x")
	got, err := e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{SecretId: aws.String("p")})
	if err != nil || got.ResourcePolicy != nil || *got.Name != "p" {
		t.Fatalf("GetResourcePolicy(none) = %+v, %v", got, err)
	}
	policy := `{"Version":"2012-10-17","Statement":[]}`
	if _, err := e.client.PutResourcePolicy(ctx, &sdk.PutResourcePolicyInput{SecretId: aws.String("p"), ResourcePolicy: aws.String(policy)}); err != nil {
		t.Fatal(err)
	}
	got, err = e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{SecretId: aws.String("p")})
	if err != nil || *got.ResourcePolicy != policy {
		t.Fatalf("GetResourcePolicy = %+v, %v", got, err)
	}
	var malformed *types.MalformedPolicyDocumentException
	if _, err := e.client.PutResourcePolicy(ctx, &sdk.PutResourcePolicyInput{SecretId: aws.String("p"), ResourcePolicy: aws.String("not json")}); !errors.As(err, &malformed) {
		t.Fatalf("a bad policy = %v, want MalformedPolicyDocumentException", err)
	}
	if _, err := e.client.DeleteResourcePolicy(ctx, &sdk.DeleteResourcePolicyInput{SecretId: aws.String("p")}); err != nil {
		t.Fatal(err)
	}
	if got, _ = e.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{SecretId: aws.String("p")}); got.ResourcePolicy != nil {
		t.Fatalf("the policy survived its deletion: %v", *got.ResourcePolicy)
	}
	v, err := e.client.ValidateResourcePolicy(ctx, &sdk.ValidateResourcePolicyInput{ResourcePolicy: aws.String(policy)})
	if err != nil || !v.PolicyValidationPassed {
		t.Fatalf("ValidateResourcePolicy = %+v, %v", v, err)
	}
}

func TestSDKRotationIsStoredNotRun(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.create(t, "r", "x")
	lambda := "arn:aws:lambda:eu-central-1:000000000000:function:rotate"
	out, err := e.client.RotateSecret(ctx, &sdk.RotateSecretInput{
		SecretId: aws.String("r"), RotationLambdaARN: aws.String(lambda),
		RotationRules: &types.RotationRulesType{AutomaticallyAfterDays: aws.Int64(30)},
	})
	if err != nil || out.VersionId != nil {
		t.Fatalf("RotateSecret = %+v, %v", out, err)
	}
	d, err := e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("r")})
	if err != nil || !*d.RotationEnabled || *d.RotationLambdaARN != lambda || *d.RotationRules.AutomaticallyAfterDays != 30 ||
		!d.NextRotationDate.Equal(start.Add(30*24*time.Hour)) {
		t.Fatalf("DescribeSecret = %+v, %v", d, err)
	}
	list, _ := e.client.ListSecretVersionIds(ctx, &sdk.ListSecretVersionIdsInput{SecretId: aws.String("r"), IncludeDeprecated: aws.Bool(true)})
	if len(list.Versions) != 1 {
		t.Fatalf("a rotation made a version: %+v", list.Versions)
	}
	if _, err := e.client.CancelRotateSecret(ctx, &sdk.CancelRotateSecretInput{SecretId: aws.String("r")}); err != nil {
		t.Fatal(err)
	}
	if d, _ = e.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("r")}); d.RotationEnabled != nil {
		t.Fatal("rotation is still enabled after CancelRotateSecret")
	}
}

func TestUnsupportedOperationNamesIt(t *testing.T) {
	e := newEnv(t)
	_, err := e.client.ReplicateSecretToRegions(t.Context(), &sdk.ReplicateSecretToRegionsInput{
		SecretId: aws.String("x"), AddReplicaRegions: []types.ReplicaRegionType{{Region: aws.String("us-east-1")}},
	})
	var ae smithy.APIError
	if !errors.As(err, &ae) || ae.ErrorCode() != "UnsupportedOperation" || !strings.Contains(ae.ErrorMessage(), "ReplicateSecretToRegions") {
		t.Fatalf("err = %v", err)
	}
}

func TestPlainRequestWithoutTarget(t *testing.T) {
	e := newEnv(t)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, e.url, strings.NewReader("{}"))
	req.Header.Set("X-Amz-Target", "secretsmanager.ListSecrets")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amzn-RequestId") == "" {
		t.Fatalf("status %d, headers %v", resp.StatusCode, resp.Header)
	}
}

func TestSDKReset(t *testing.T) {
	e := newEnv(t)
	e.create(t, "gone", "x")
	e.svc.Reset()
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.GetSecretValue(t.Context(), &sdk.GetSecretValueInput{SecretId: aws.String("gone")}); !errors.As(err, &notFound) {
		t.Fatalf("after Reset = %v", err)
	}
}

func TestSDKListSecretsSortBy(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	// Created in the order b, c, a; changed in the order a, b, c; only c and
	// then a read (on different days).
	for _, n := range []string{"b", "c", "a"} {
		e.create(t, n, "x")
		e.clock.Advance(time.Minute)
	}
	for _, n := range []string{"a", "b", "c"} {
		if _, err := e.client.UpdateSecret(ctx, &sdk.UpdateSecretInput{SecretId: aws.String(n), Description: aws.String("d")}); err != nil {
			t.Fatal(err)
		}
		e.clock.Advance(time.Minute)
	}
	e.value(t, "c")
	e.clock.Advance(48 * time.Hour)
	e.value(t, "a")

	names := func(in *sdk.ListSecretsInput) []string {
		t.Helper()
		var out []string
		for {
			page, err := e.client.ListSecrets(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range page.SecretList {
				out = append(out, *s.Name)
			}
			if page.NextToken == nil {
				return out
			}
			in.NextToken = page.NextToken
		}
	}
	for _, tc := range []struct {
		by    types.SortByType
		order types.SortOrderType
		want  string
	}{
		{"", "", "[b c a]"},
		{"", types.SortOrderTypeDesc, "[a c b]"},
		{types.SortByTypeCreatedDate, types.SortOrderTypeAsc, "[b c a]"},
		{types.SortByTypeName, "", "[a b c]"},
		{types.SortByTypeName, types.SortOrderTypeDesc, "[c b a]"},
		{types.SortByTypeLastChangedDate, "", "[a b c]"},
		{types.SortByTypeLastChangedDate, types.SortOrderTypeDesc, "[c b a]"},
		{types.SortByTypeLastAccessedDate, "", "[b c a]"},
		{types.SortByTypeLastAccessedDate, types.SortOrderTypeDesc, "[a c b]"},
	} {
		for _, max := range []int32{1, 2, 100} {
			got := fmt.Sprint(names(&sdk.ListSecretsInput{SortBy: tc.by, SortOrder: tc.order, MaxResults: aws.Int32(max)}))
			if got != tc.want {
				t.Errorf("SortBy %q SortOrder %q MaxResults %d = %s, want %s", tc.by, tc.order, max, got, tc.want)
			}
		}
	}

	if _, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{SortBy: "size"}); code(err) != "ValidationException" {
		t.Fatalf("an unknown SortBy = %v, want ValidationException", err)
	}
	// A token is good for the ordering it was made for only.
	page, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{SortBy: types.SortByTypeName, MaxResults: aws.Int32(1)})
	if err != nil || page.NextToken == nil {
		t.Fatalf("ListSecrets = %+v, %v", page, err)
	}
	var token *types.InvalidNextTokenException
	if _, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{NextToken: page.NextToken}); !errors.As(err, &token) {
		t.Fatalf("a name token with the default order = %v, want InvalidNextTokenException", err)
	}
}

func TestSDKListSecretsDescriptionFilterIgnoresCase(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for n, d := range map[string]string{"one": "Production Database", "two": "staging database"} {
		if _, err := e.client.CreateSecret(ctx, &sdk.CreateSecretInput{Name: aws.String(n), SecretString: aws.String("x"), Description: aws.String(d)}); err != nil {
			t.Fatal(err)
		}
	}
	list := func(key types.FilterNameStringType, v string) string {
		t.Helper()
		out, err := e.client.ListSecrets(ctx, &sdk.ListSecretsInput{SortBy: types.SortByTypeName, Filters: []types.Filter{{Key: key, Values: []string{v}}}})
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, s := range out.SecretList {
			names = append(names, *s.Name)
		}
		return fmt.Sprint(names)
	}
	if got := list(types.FilterNameStringTypeDescription, "production"); got != "[one]" {
		t.Errorf("description production = %s", got)
	}
	if got := list(types.FilterNameStringTypeDescription, "STAGING DATA"); got != "[two]" {
		t.Errorf("description STAGING DATA = %s", got)
	}
	if got := list(types.FilterNameStringTypeDescription, "!PRODUCTION"); got != "[two]" {
		t.Errorf("description !PRODUCTION = %s", got)
	}
	// name stays case-sensitive.
	if got := list(types.FilterNameStringTypeName, "ONE"); got != "[]" {
		t.Errorf("name ONE = %s", got)
	}
}

func TestSDKForceDeleteOfAMissingSecretSucceeds(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("never"), ForceDeleteWithoutRecovery: aws.Bool(true)})
	if err != nil {
		t.Fatalf("forced DeleteSecret(missing) = %v, want success", err)
	}
	if *out.Name != "never" || !strings.Contains(*out.ARN, ":secret:never-") || !out.DeletionDate.Equal(start) {
		t.Fatalf("forced DeleteSecret(missing) = %+v", out)
	}
	arn := e.create(t, "gone", "x").ARN
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: arn, ForceDeleteWithoutRecovery: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	again, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: arn, ForceDeleteWithoutRecovery: aws.Bool(true)})
	if err != nil || *again.ARN != *arn || *again.Name != "gone" {
		t.Fatalf("forced DeleteSecret(already deleted) = %+v, %v", again, err)
	}
	// Without force a missing secret is still an error.
	var notFound *types.ResourceNotFoundException
	if _, err := e.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("never")}); !errors.As(err, &notFound) {
		t.Fatalf("DeleteSecret(missing) = %v, want ResourceNotFoundException", err)
	}
}
