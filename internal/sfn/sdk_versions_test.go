package sfn_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"
)

// passing is a definition whose executions output {"v": value}.
func passing(value string) string {
	return `{"StartAt":"P","States":{"P":{"Type":"Pass","Result":{"v":"` + value + `"},"End":true}}}`
}

// waitDone polls an execution until it is no longer running, for up to 30
// seconds of real time.
func (e *env) waitDone(t *testing.T, arn string) *awssfn.DescribeExecutionOutput {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		out, err := e.client.DescribeExecution(t.Context(), &awssfn.DescribeExecutionInput{ExecutionArn: aws.String(arn)})
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != types.ExecutionStatusRunning {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("execution %s still running", arn)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *env) run(t *testing.T, machineARN string) *awssfn.DescribeExecutionOutput {
	t.Helper()
	out, err := e.client.StartExecution(t.Context(), &awssfn.StartExecutionInput{StateMachineArn: aws.String(machineARN)})
	if err != nil {
		t.Fatalf("StartExecution %s: %v", machineARN, err)
	}
	return e.waitDone(t, aws.ToString(out.ExecutionArn))
}

func routes(weights ...any) []types.RoutingConfigurationListItem {
	var out []types.RoutingConfigurationListItem
	for i := 0; i < len(weights); i += 2 {
		out = append(out, types.RoutingConfigurationListItem{
			StateMachineVersionArn: aws.String(weights[i].(string)), Weight: int32(weights[i+1].(int)),
		})
	}
	return out
}

func TestSDKPublishStateMachineVersions(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("orders"), Definition: aws.String(passing("one")), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		Publish: true, VersionDescription: aws.String("first"),
	})
	if err != nil {
		t.Fatal(err)
	}
	arn := aws.ToString(created.StateMachineArn)
	if got := aws.ToString(created.StateMachineVersionArn); got != arn+":1" {
		t.Fatalf("StateMachineVersionArn = %q, want %s:1", got, arn)
	}
	fresh, err := e.client.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn)})
	if err != nil || fresh.RevisionId != nil {
		t.Fatalf("a machine never updated: revision %v, error %v", aws.ToString(fresh.RevisionId), err)
	}

	_, err = e.client.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("other"), Definition: aws.String(passing("x")), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"),
		VersionDescription: aws.String("no publish"),
	})
	var validation *types.ValidationException
	if !errors.As(err, &validation) {
		t.Errorf("versionDescription without publish: %v, want ValidationException", err)
	}

	updated, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("two")),
		Publish: true, VersionDescription: aws.String("second"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(updated.StateMachineVersionArn) != arn+":2" || aws.ToString(updated.RevisionId) == "" {
		t.Fatalf("UpdateStateMachine = version %q, revision %q", aws.ToString(updated.StateMachineVersionArn), aws.ToString(updated.RevisionId))
	}
	latest, err := e.client.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn)})
	if err != nil || aws.ToString(latest.RevisionId) != aws.ToString(updated.RevisionId) {
		t.Errorf("DescribeStateMachine revision = %q, want %q (%v)", aws.ToString(latest.RevisionId), aws.ToString(updated.RevisionId), err)
	}

	v1, err := e.client.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn + ":1")})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(v1.StateMachineArn) != arn+":1" || aws.ToString(v1.Definition) != passing("one") ||
		aws.ToString(v1.Description) != "first" || aws.ToString(v1.Name) != "orders" ||
		aws.ToString(v1.RoleArn) != "arn:aws:iam::000000000000:role/r" {
		t.Errorf("version 1 = %+v", v1)
	}

	// Publishing the current revision again returns its version.
	again, err := e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{StateMachineArn: aws.String(arn)})
	if err != nil || aws.ToString(again.StateMachineVersionArn) != arn+":2" {
		t.Errorf("publishing a published revision = %v, %v; want version 2", aws.ToString(again.StateMachineVersionArn), err)
	}
	_, err = e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{
		StateMachineArn: aws.String(arn), RevisionId: aws.String("INITIAL"),
	})
	var conflict *types.ConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("publishing a stale revision: %v, want ConflictException", err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("three")),
	}); err != nil {
		t.Fatal(err)
	}
	current, err := e.client.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	v3, err := e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{
		StateMachineArn: aws.String(arn), RevisionId: current.RevisionId, Description: aws.String("third"),
	})
	if err != nil || aws.ToString(v3.StateMachineVersionArn) != arn+":3" || v3.CreationDate == nil {
		t.Errorf("PublishStateMachineVersion with the current revision = %+v, %v", v3, err)
	}

	var arns []string
	var token *string
	for {
		page, err := e.client.ListStateMachineVersions(ctx, &awssfn.ListStateMachineVersionsInput{
			StateMachineArn: aws.String(arn), MaxResults: 2, NextToken: token,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range page.StateMachineVersions {
			arns = append(arns, aws.ToString(v.StateMachineVersionArn))
		}
		if token = page.NextToken; token == nil {
			break
		}
	}
	if want := []string{arn + ":3", arn + ":2", arn + ":1"}; strings.Join(arns, " ") != strings.Join(want, " ") {
		t.Errorf("ListStateMachineVersions = %v, want %v", arns, want)
	}

	// A version is a snapshot: each runs its own definition.
	for version, want := range map[string]string{arn + ":1": `{"v":"one"}`, arn + ":3": `{"v":"three"}`, arn: `{"v":"three"}`} {
		if out := e.run(t, version); aws.ToString(out.Output) != want {
			t.Errorf("execution of %s: output %s, want %s", version, aws.ToString(out.Output), want)
		}
	}

	_, err = e.client.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn + ":9")})
	var missing *types.StateMachineDoesNotExist
	if !errors.As(err, &missing) {
		t.Errorf("describing a missing version: %v, want StateMachineDoesNotExist", err)
	}
	_, err = e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn + ":9")})
	if !errors.As(err, &missing) {
		t.Errorf("starting a missing version: %v, want StateMachineDoesNotExist", err)
	}
	_, err = e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn + ":1"), Definition: aws.String(passing("x")),
	})
	var invalidArn *types.InvalidArn
	if !errors.As(err, &invalidArn) {
		t.Errorf("updating a version: %v, want InvalidArn", err)
	}

	if _, err := e.client.DeleteStateMachineVersion(ctx, &awssfn.DeleteStateMachineVersionInput{
		StateMachineVersionArn: aws.String(arn + ":2"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.DeleteStateMachineVersion(ctx, &awssfn.DeleteStateMachineVersionInput{
		StateMachineVersionArn: aws.String(arn + ":2"),
	}); err != nil {
		t.Errorf("deleting a deleted version: %v", err)
	}
	next, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("four")), Publish: true,
	})
	if err != nil || aws.ToString(next.StateMachineVersionArn) != arn+":4" {
		t.Errorf("a version number is never reused: got %q, %v", aws.ToString(next.StateMachineVersionArn), err)
	}

	// Deleting the machine deletes its versions.
	if _, err := e.client.DeleteStateMachine(ctx, &awssfn.DeleteStateMachineInput{StateMachineArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	_ = e.create(t, "orders", passing("new"))
	list, err := e.client.ListStateMachineVersions(ctx, &awssfn.ListStateMachineVersionsInput{StateMachineArn: aws.String(arn)})
	if err != nil || len(list.StateMachineVersions) != 0 {
		t.Errorf("versions of a re-created machine: %+v, %v", list, err)
	}
}

func TestSDKStateMachineAliases(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	arn := e.create(t, "orders", passing("one"))
	if _, err := e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{StateMachineArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("two")), Publish: true,
	}); err != nil {
		t.Fatal(err)
	}
	v1, v2 := arn+":1", arn+":2"
	other := e.create(t, "other", passing("x"))
	if _, err := e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{StateMachineArn: aws.String(other)}); err != nil {
		t.Fatal(err)
	}

	created, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("PROD"), Description: aws.String("production"), RoutingConfiguration: routes(v1, 100),
	})
	if err != nil {
		t.Fatal(err)
	}
	aliasARN := aws.ToString(created.StateMachineAliasArn)
	if aliasARN != arn+":PROD" {
		t.Fatalf("alias ARN = %s", aliasARN)
	}
	same, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("PROD"), Description: aws.String("production"), RoutingConfiguration: routes(v1, 100),
	})
	if err != nil || aws.ToString(same.StateMachineAliasArn) != aliasARN {
		t.Errorf("creating the same alias again = %v, %v", same, err)
	}
	_, err = e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("PROD"), RoutingConfiguration: routes(v2, 100),
	})
	var conflict *types.ConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("creating a different alias of the same name: %v, want ConflictException", err)
	}

	var validation *types.ValidationException
	for what, in := range map[string]*awssfn.CreateStateMachineAliasInput{
		"weights adding up to 90":     {Name: aws.String("a"), RoutingConfiguration: routes(v1, 40, v2, 50)},
		"three versions":              {Name: aws.String("a"), RoutingConfiguration: routes(v1, 50, v2, 50, v1, 0)},
		"the same version twice":      {Name: aws.String("a"), RoutingConfiguration: routes(v1, 50, v1, 50)},
		"versions of two machines":    {Name: aws.String("a"), RoutingConfiguration: routes(v1, 50, other+":1", 50)},
		"an unqualified machine ARN":  {Name: aws.String("a"), RoutingConfiguration: routes(arn, 100)},
		"a name that is a number":     {Name: aws.String("42"), RoutingConfiguration: routes(v1, 100)},
		"a name with a slash":         {Name: aws.String("a/b"), RoutingConfiguration: routes(v1, 100)},
		"a description too long":      {Name: aws.String("a"), Description: aws.String(strings.Repeat("d", 257)), RoutingConfiguration: routes(v1, 100)},
		"an empty routing":            {Name: aws.String("a"), RoutingConfiguration: []types.RoutingConfigurationListItem{}},
		"a weight greater than 100":   {Name: aws.String("a"), RoutingConfiguration: routes(v1, 101)},
		"a negative and a big weight": {Name: aws.String("a"), RoutingConfiguration: routes(v1, -10, v2, 110)},
	} {
		if _, err := e.client.CreateStateMachineAlias(ctx, in); !errors.As(err, &validation) {
			t.Errorf("alias with %s: %v, want ValidationException", what, err)
		}
	}
	_, err = e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("a"), RoutingConfiguration: routes(arn+":7", 100),
	})
	var notFound *types.ResourceNotFound
	if !errors.As(err, &notFound) {
		t.Errorf("alias of a missing version: %v, want ResourceNotFound", err)
	}

	described, err := e.client.DescribeStateMachineAlias(ctx, &awssfn.DescribeStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(described.Name) != "PROD" || aws.ToString(described.Description) != "production" ||
		len(described.RoutingConfiguration) != 1 || aws.ToString(described.RoutingConfiguration[0].StateMachineVersionArn) != v1 ||
		described.RoutingConfiguration[0].Weight != 100 || described.CreationDate == nil || described.UpdateDate == nil {
		t.Errorf("DescribeStateMachineAlias = %+v", described)
	}

	// An alias holds its versions.
	_, err = e.client.DeleteStateMachineVersion(ctx, &awssfn.DeleteStateMachineVersionInput{StateMachineVersionArn: aws.String(v1)})
	if !errors.As(err, &conflict) {
		t.Errorf("deleting a version an alias routes to: %v, want ConflictException", err)
	}

	if _, err := e.client.UpdateStateMachineAlias(ctx, &awssfn.UpdateStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)}); !errors.As(err, &validation) {
		t.Errorf("an update with nothing to change: %v, want ValidationException", err)
	}
	if _, err := e.client.UpdateStateMachineAlias(ctx, &awssfn.UpdateStateMachineAliasInput{
		StateMachineAliasArn: aws.String(aliasARN), RoutingConfiguration: routes(other+":1", 100),
	}); !errors.As(err, &validation) {
		t.Errorf("routing an alias to another machine's version: %v, want ValidationException", err)
	}
	e.advance(time.Minute)
	updated, err := e.client.UpdateStateMachineAlias(ctx, &awssfn.UpdateStateMachineAliasInput{
		StateMachineAliasArn: aws.String(aliasARN), RoutingConfiguration: routes(v2, 100),
	})
	if err != nil || !updated.UpdateDate.Equal(start.Add(time.Minute)) {
		t.Fatalf("UpdateStateMachineAlias = %+v, %v", updated, err)
	}
	if _, err := e.client.DeleteStateMachineVersion(ctx, &awssfn.DeleteStateMachineVersionInput{StateMachineVersionArn: aws.String(v1)}); err != nil {
		t.Errorf("deleting a version no alias routes to: %v", err)
	}
	after, err := e.client.DescribeStateMachineAlias(ctx, &awssfn.DescribeStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)})
	if err != nil || aws.ToString(after.Description) != "production" || aws.ToString(after.RoutingConfiguration[0].StateMachineVersionArn) != v2 {
		t.Errorf("after the update: %+v, %v", after, err)
	}

	if _, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("BETA"), RoutingConfiguration: routes(v2, 100),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("three")), Publish: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("NEXT"), RoutingConfiguration: routes(arn+":3", 100),
	}); err != nil {
		t.Fatal(err)
	}
	all, err := e.client.ListStateMachineAliases(ctx, &awssfn.ListStateMachineAliasesInput{StateMachineArn: aws.String(arn)})
	if err != nil || len(all.StateMachineAliases) != 3 || aws.ToString(all.StateMachineAliases[0].StateMachineAliasArn) != arn+":NEXT" ||
		aws.ToString(all.StateMachineAliases[2].StateMachineAliasArn) != aliasARN {
		t.Errorf("ListStateMachineAliases = %+v, %v; want the newest first", all, err)
	}
	ofV2, err := e.client.ListStateMachineAliases(ctx, &awssfn.ListStateMachineAliasesInput{StateMachineArn: aws.String(v2)})
	if err != nil || len(ofV2.StateMachineAliases) != 2 {
		t.Errorf("aliases of version 2 = %+v, %v; want BETA and PROD", ofV2, err)
	}
	firstPage, err := e.client.ListStateMachineAliases(ctx, &awssfn.ListStateMachineAliasesInput{StateMachineArn: aws.String(arn), MaxResults: 2})
	if err != nil || len(firstPage.StateMachineAliases) != 2 || firstPage.NextToken == nil {
		t.Errorf("a page of aliases = %+v, %v", firstPage, err)
	}
	_, err = e.client.ListStateMachineAliases(ctx, &awssfn.ListStateMachineAliasesInput{
		StateMachineArn: aws.String("arn:aws:states:eu-central-1:000000000000:stateMachine:ghost"),
	})
	var missingMachine *types.StateMachineDoesNotExist
	if !errors.As(err, &missingMachine) {
		t.Errorf("aliases of a missing machine: %v, want StateMachineDoesNotExist", err)
	}

	if _, err := e.client.DeleteStateMachineAlias(ctx, &awssfn.DeleteStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.DescribeStateMachineAlias(ctx, &awssfn.DescribeStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)}); !errors.As(err, &notFound) {
		t.Errorf("describing a deleted alias: %v, want ResourceNotFound", err)
	}
	if _, err := e.client.DeleteStateMachineAlias(ctx, &awssfn.DeleteStateMachineAliasInput{StateMachineAliasArn: aws.String(aliasARN)}); !errors.As(err, &notFound) {
		t.Errorf("deleting a deleted alias: %v, want ResourceNotFound", err)
	}
	_, err = e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(aliasARN)})
	if !errors.As(err, &missingMachine) {
		t.Errorf("starting a deleted alias: %v, want StateMachineDoesNotExist", err)
	}

	// A machine has at most 100 aliases.
	for i := 2; i < 100; i++ {
		if _, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
			Name: aws.String(fmt.Sprintf("a%d", i)), RoutingConfiguration: routes(v2, 100),
		}); err != nil {
			t.Fatalf("alias %d: %v", i, err)
		}
	}
	_, err = e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("one-too-many"), RoutingConfiguration: routes(v2, 100),
	})
	var quota *types.ServiceQuotaExceededException
	if !errors.As(err, &quota) {
		t.Errorf("the 101st alias: %v, want ServiceQuotaExceededException", err)
	}

	// Deleting the machine deletes its aliases.
	if _, err := e.client.DeleteStateMachine(ctx, &awssfn.DeleteStateMachineInput{StateMachineArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	_ = e.create(t, "orders", passing("new"))
	if _, err := e.client.DescribeStateMachineAlias(ctx, &awssfn.DescribeStateMachineAliasInput{StateMachineAliasArn: aws.String(arn + ":BETA")}); !errors.As(err, &notFound) {
		t.Errorf("an alias of a deleted machine: %v, want ResourceNotFound", err)
	}
}

func TestSDKExecutionsOfVersionsAndAliases(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	draws := make(chan int, 10)
	e.svc.SetRoutingRandom(func(n int) int {
		if n != 100 {
			t.Errorf("routing draws in [0, %d), want [0, 100)", n)
		}
		return <-draws
	})
	arn := e.create(t, "orders", passing("one"))
	if _, err := e.client.PublishStateMachineVersion(ctx, &awssfn.PublishStateMachineVersionInput{StateMachineArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("two")), Publish: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("latest")),
	}); err != nil {
		t.Fatal(err)
	}
	v1, v2 := arn+":1", arn+":2"
	canary, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("canary"), RoutingConfiguration: routes(v1, 90, v2, 10),
	})
	if err != nil {
		t.Fatal(err)
	}
	aliasARN := aws.ToString(canary.StateMachineAliasArn)

	fromVersion := e.run(t, v1)
	if aws.ToString(fromVersion.Output) != `{"v":"one"}` || aws.ToString(fromVersion.StateMachineVersionArn) != v1 ||
		fromVersion.StateMachineAliasArn != nil || aws.ToString(fromVersion.StateMachineArn) != arn {
		t.Errorf("execution of version 1 = %+v", fromVersion)
	}
	draws <- 89 // below 90: version 1
	first := e.run(t, aliasARN)
	draws <- 90 // version 2
	second := e.run(t, aliasARN)
	if aws.ToString(first.Output) != `{"v":"one"}` || aws.ToString(first.StateMachineVersionArn) != v1 ||
		aws.ToString(first.StateMachineAliasArn) != aliasARN {
		t.Errorf("first execution of the alias = %+v", first)
	}
	if aws.ToString(second.Output) != `{"v":"two"}` || aws.ToString(second.StateMachineVersionArn) != v2 ||
		aws.ToString(second.StateMachineAliasArn) != aliasARN {
		t.Errorf("second execution of the alias = %+v", second)
	}
	plain := e.run(t, arn)
	if aws.ToString(plain.Output) != `{"v":"latest"}` || plain.StateMachineVersionArn != nil || plain.StateMachineAliasArn != nil {
		t.Errorf("execution of the machine = %+v", plain)
	}
	started := e.history(t, aws.ToString(second.ExecutionArn))[0].ExecutionStartedEventDetails
	if started == nil || aws.ToString(started.StateMachineVersionArn) != v2 || aws.ToString(started.StateMachineAliasArn) != aliasARN {
		t.Errorf("ExecutionStarted details = %+v", started)
	}

	list := func(machineARN string) []string {
		t.Helper()
		out, err := e.client.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: aws.String(machineARN)})
		if err != nil {
			t.Fatalf("ListExecutions %s: %v", machineARN, err)
		}
		var arns []string
		for _, x := range out.Executions {
			arns = append(arns, aws.ToString(x.ExecutionArn))
		}
		return arns
	}
	name := func(d *awssfn.DescribeExecutionOutput) string { return aws.ToString(d.ExecutionArn) }
	if got, want := list(v1), []string{name(first), name(fromVersion)}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("executions of version 1 = %v, want %v", got, want)
	}
	if got, want := list(aliasARN), []string{name(second), name(first)}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("executions of the alias = %v, want %v", got, want)
	}
	if got := list(arn); len(got) != 4 {
		t.Errorf("executions of the machine = %v, want all 4", got)
	}
	items, err := e.client.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: aws.String(aliasARN)})
	if err != nil || aws.ToString(items.Executions[0].StateMachineVersionArn) != v2 || aws.ToString(items.Executions[0].StateMachineAliasArn) != aliasARN {
		t.Errorf("an alias execution's list item = %+v, %v", items, err)
	}
	var notFound *types.ResourceNotFound
	if _, err := e.client.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: aws.String(arn + ":8")}); !errors.As(err, &notFound) {
		t.Errorf("executions of a missing version: %v, want ResourceNotFound", err)
	}

	// A nested execution can start a version or an alias.
	parent := e.create(t, "parent", `{"StartAt":"Child","States":{"Child":{"Type":"Task",
	  "Resource":"arn:aws:states:::states:startExecution.sync:2",
	  "Parameters":{"StateMachineArn":"`+aliasARN+`","Input":{}},"OutputPath":"$.Output","End":true}}}`)
	draws <- 95
	if out := e.run(t, parent); aws.ToString(out.Output) != `{"v":"two"}` {
		t.Errorf("a nested execution of the alias: %s (%s %s)", aws.ToString(out.Output), aws.ToString(out.Error), aws.ToString(out.Cause))
	}
	if got := list(v2); len(got) != 2 {
		t.Errorf("executions of version 2 after the nested one = %v", got)
	}
}

func TestSDKRunningExecutionKeepsItsVersion(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	arn := e.create(t, "slow", `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":60,"Next":"P"},
	  "P":{"Type":"Pass","Result":"old","End":true}}}`)
	started, err := e.client.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, e, aws.ToString(started.ExecutionArn), types.HistoryEventTypeWaitStateEntered)
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: aws.String(arn), Definition: aws.String(passing("new")), Publish: true,
	}); err != nil {
		t.Fatal(err)
	}
	e.advance(time.Minute)
	if out := e.waitDone(t, aws.ToString(started.ExecutionArn)); aws.ToString(out.Output) != `"old"` {
		t.Errorf("a running execution after an update: output %s, want the definition it started with", aws.ToString(out.Output))
	}
}

func TestSDKSyncExecutionOfAVersion(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("fast"), RoleArn: aws.String("arn:aws:iam::000000000000:role/r"), Type: types.StateMachineTypeExpress,
		Definition: aws.String(passing("one")), Publish: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.UpdateStateMachine(ctx, &awssfn.UpdateStateMachineInput{
		StateMachineArn: created.StateMachineArn, Definition: aws.String(passing("two")),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.CreateStateMachineAlias(ctx, &awssfn.CreateStateMachineAliasInput{
		Name: aws.String("live"), RoutingConfiguration: routes(aws.ToString(created.StateMachineVersionArn), 100),
	}); err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{aws.ToString(created.StateMachineVersionArn), aws.ToString(created.StateMachineArn) + ":live"} {
		out, err := e.client.StartSyncExecution(ctx, &awssfn.StartSyncExecutionInput{StateMachineArn: aws.String(target)}, noHostPrefix)
		if err != nil || aws.ToString(out.Output) != `{"v":"one"}` {
			t.Errorf("StartSyncExecution of %s = %+v, %v", target, out, err)
		}
	}
}
