package secretsmanager_test

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
)

func TestSnapshotRoundTrip(t *testing.T) {
	a := newEnv(t)
	ctx := t.Context()
	created := a.create(t, "keep/me", "v1")
	a.clock.Advance(time.Minute)
	if _, err := a.client.PutSecretValue(ctx, &sdk.PutSecretValueInput{SecretId: aws.String("keep/me"), SecretBinary: []byte{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.TagResource(ctx, &sdk.TagResourceInput{SecretId: aws.String("keep/me"), Tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.PutResourcePolicy(ctx, &sdk.PutResourcePolicyInput{SecretId: aws.String("keep/me"), ResourcePolicy: aws.String(`{}`)}); err != nil {
		t.Fatal(err)
	}
	a.create(t, "skip/me", "x")
	if _, err := a.client.DeleteSecret(ctx, &sdk.DeleteSecretInput{SecretId: aws.String("keep/me"), RecoveryWindowInDays: aws.Int64(10)}); err != nil {
		t.Fatal(err)
	}

	data, err := a.svc.Snapshot(func(name string) bool { return strings.HasPrefix(name, "keep/") })
	if err != nil {
		t.Fatal(err)
	}
	b := newEnv(t)
	if err := b.svc.Restore(data, nil); err != nil {
		t.Fatal(err)
	}
	d, err := b.client.DescribeSecret(ctx, &sdk.DescribeSecretInput{SecretId: aws.String("keep/me")})
	if err != nil {
		t.Fatal(err)
	}
	if *d.ARN != *created.ARN || len(d.VersionIdsToStages) != 2 || d.DeletedDate == nil || len(d.Tags) != 1 {
		t.Fatalf("restored = %+v", d)
	}
	if _, err := b.client.RestoreSecret(ctx, &sdk.RestoreSecretInput{SecretId: aws.String("keep/me")}); err != nil {
		t.Fatal(err)
	}
	got := b.value(t, "keep/me")
	if len(got.SecretBinary) != 3 || got.SecretString != nil {
		t.Fatalf("restored value = %+v", got)
	}
	p, _ := b.client.GetResourcePolicy(ctx, &sdk.GetResourcePolicyInput{SecretId: aws.String("keep/me")})
	if p.ResourcePolicy == nil || *p.ResourcePolicy != "{}" {
		t.Fatalf("policy = %+v", p)
	}
	if l, _ := b.client.ListSecrets(ctx, &sdk.ListSecretsInput{}); len(l.SecretList) != 1 {
		t.Fatalf("the filter kept %d secrets, want 1", len(l.SecretList))
	}

	if err := b.svc.Restore([]byte(`{"format":99}`), nil); err == nil {
		t.Fatal("a state of another format was accepted")
	}
	if err := b.svc.Restore([]byte(`nope`), nil); err == nil {
		t.Fatal("a corrupt state was accepted")
	}
}

func TestEnsureSecretKeepsAnExistingOne(t *testing.T) {
	e := newEnv(t)
	if err := e.svc.EnsureSecret("m", "first"); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.EnsureSecret("m", "second"); err != nil {
		t.Fatal(err)
	}
	if got := e.value(t, "m"); *got.SecretString != "first" {
		t.Fatalf("value = %s", *got.SecretString)
	}
	if err := e.svc.EnsureSecret("bad name", "x"); err == nil {
		t.Fatal("an invalid name was accepted")
	}
}
