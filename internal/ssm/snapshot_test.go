package ssm_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
)

func TestSnapshotRoundTrip(t *testing.T) {
	a := newEnv(t)
	ctx := t.Context()
	a.put(t, "/keep/p", "one", types.ParameterTypeSecureString)
	a.overwrite(t, "/keep/p", "two")
	if _, err := a.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/keep/p"), ParameterVersion: aws.Int64(1), Labels: []string{"first"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.AddTagsToResource(ctx, &sdk.AddTagsToResourceInput{
		ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/keep/p"), Tags: []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	}); err != nil {
		t.Fatal(err)
	}
	a.put(t, "/skip/p", "x", types.ParameterTypeString)

	data, err := a.svc.Snapshot(func(name string) bool { return strings.HasPrefix(name, "/keep/") })
	if err != nil {
		t.Fatal(err)
	}
	b := newEnv(t)
	if err := b.svc.Restore(data, nil); err != nil {
		t.Fatal(err)
	}
	if p := b.get(t, "/keep/p"); *p.Value != "two" || p.Version != 2 || p.Type != types.ParameterTypeSecureString {
		t.Fatalf("restored = %+v", p)
	}
	if p := b.get(t, "/keep/p:first"); *p.Value != "one" {
		t.Fatalf("restored label = %+v", p)
	}
	tags, _ := b.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/keep/p")})
	if len(tags.TagList) != 1 {
		t.Fatalf("restored tags = %+v", tags.TagList)
	}
	if d, _ := b.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{}); len(d.Parameters) != 1 {
		t.Fatalf("the filter kept %d parameters, want 1", len(d.Parameters))
	}
	if out := b.overwrite(t, "/keep/p", "three"); out.Version != 3 {
		t.Fatalf("the next version = %d", out.Version)
	}
	if err := b.svc.Restore([]byte(`{"format":99}`), nil); err == nil {
		t.Fatal("a state of another format was accepted")
	}
	if err := b.svc.Restore([]byte(`nope`), nil); err == nil {
		t.Fatal("a corrupt state was accepted")
	}
}

func TestEnsureParameterKeepsAnExistingOne(t *testing.T) {
	e := newEnv(t)
	if err := e.svc.EnsureParameter("/m", "first", ""); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.EnsureParameter("/m", "second", "StringList"); err != nil {
		t.Fatal(err)
	}
	if p := e.get(t, "/m"); *p.Value != "first" || p.Type != types.ParameterTypeString {
		t.Fatalf("parameter = %+v", p)
	}
	if err := e.svc.EnsureParameter("/bad name", "x", ""); err == nil {
		t.Fatal("an invalid name was accepted")
	}
	if err := e.svc.EnsureParameter("/t", "x", "Nope"); err == nil {
		t.Fatal("an invalid type was accepted")
	}
}
