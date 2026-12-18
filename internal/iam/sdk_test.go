package iam_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/iam"
)

const trust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

const readOrders = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:GetItem","Resource":"*"}]}`

type env struct {
	svc    *iam.Service
	client *awsiam.Client
}

func newEnv(t *testing.T) env {
	t.Helper()
	svc := iam.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clock.System{})
	srv := httptest.NewServer(gateway.New(svc))
	t.Cleanup(srv.Close)
	return env{svc: svc, client: newClient(srv.URL, "test")}
}

func newClient(endpoint, key string) *awsiam.Client {
	return awsiam.New(awsiam.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: key, SecretAccessKey: "test"}, nil
		}),
	})
}

func (e env) createRole(t *testing.T, name string) *types.Role {
	t.Helper()
	out, err := e.client.CreateRole(t.Context(), &awsiam.CreateRoleInput{
		RoleName: aws.String(name), AssumeRolePolicyDocument: aws.String(trust),
	})
	if err != nil {
		t.Fatalf("CreateRole(%q): %v", name, err)
	}
	return out.Role
}

func (e env) createPolicy(t *testing.T, name string) string {
	t.Helper()
	out, err := e.client.CreatePolicy(t.Context(), &awsiam.CreatePolicyInput{
		PolicyName: aws.String(name), PolicyDocument: aws.String(readOrders),
	})
	if err != nil {
		t.Fatalf("CreatePolicy(%q): %v", name, err)
	}
	return aws.ToString(out.Policy.Arn)
}

func wantErr[E error](t *testing.T, err error, what string) {
	t.Helper()
	var target E
	if !errors.As(err, &target) {
		t.Fatalf("%s: err = %v, want %T", what, err, target)
	}
}

func decode(t *testing.T, s *string) string {
	t.Helper()
	d, err := url.QueryUnescape(aws.ToString(s))
	if err != nil {
		t.Fatalf("decoding %q: %v", aws.ToString(s), err)
	}
	return d
}

func TestSDKRoleLifecycle(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	created, err := e.client.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName: aws.String("billing-worker"), Path: aws.String("/service/"),
		AssumeRolePolicyDocument: aws.String(trust), Description: aws.String("bills"),
		Tags: []types.Tag{{Key: aws.String("team"), Value: aws.String("billing")}},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	r := created.Role
	if aws.ToString(r.Arn) != "arn:aws:iam::000000000000:role/service/billing-worker" {
		t.Fatalf("Arn = %s", aws.ToString(r.Arn))
	}
	if id := aws.ToString(r.RoleId); len(id) != 21 || id[:4] != "AROA" {
		t.Fatalf("RoleId = %s", id)
	}
	if aws.ToInt32(r.MaxSessionDuration) != 3600 || r.CreateDate == nil {
		t.Fatalf("role = %+v", r)
	}

	got, err := e.client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("BILLING-worker")})
	if err != nil {
		t.Fatalf("GetRole (names ignore case): %v", err)
	}
	if decode(t, got.Role.AssumeRolePolicyDocument) != trust {
		t.Fatalf("AssumeRolePolicyDocument = %s", aws.ToString(got.Role.AssumeRolePolicyDocument))
	}
	if len(got.Role.Tags) != 1 || aws.ToString(got.Role.Tags[0].Value) != "billing" {
		t.Fatalf("Tags = %+v", got.Role.Tags)
	}

	_, err = e.client.CreateRole(ctx, &awsiam.CreateRoleInput{RoleName: aws.String("Billing-Worker"), AssumeRolePolicyDocument: aws.String(trust)})
	wantErr[*types.EntityAlreadyExistsException](t, err, "CreateRole twice")
	_, err = e.client.CreateRole(ctx, &awsiam.CreateRoleInput{RoleName: aws.String("bad"), AssumeRolePolicyDocument: aws.String(`{"Version":"2012-10-17"}`)})
	wantErr[*types.MalformedPolicyDocumentException](t, err, "CreateRole without a Statement")
	_, err = e.client.CreateRole(ctx, &awsiam.CreateRoleInput{RoleName: aws.String("bad"), AssumeRolePolicyDocument: aws.String(`not json`)})
	wantErr[*types.MalformedPolicyDocumentException](t, err, "CreateRole with no JSON")

	if _, err := e.client.UpdateRole(ctx, &awsiam.UpdateRoleInput{RoleName: aws.String("billing-worker"),
		Description: aws.String("new"), MaxSessionDuration: aws.Int32(7200)}); err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	newTrust := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole"}}`
	if _, err := e.client.UpdateAssumeRolePolicy(ctx, &awsiam.UpdateAssumeRolePolicyInput{RoleName: aws.String("billing-worker"),
		PolicyDocument: aws.String(newTrust)}); err != nil {
		t.Fatalf("UpdateAssumeRolePolicy: %v", err)
	}
	_, err = e.client.UpdateAssumeRolePolicy(ctx, &awsiam.UpdateAssumeRolePolicyInput{RoleName: aws.String("billing-worker"),
		PolicyDocument: aws.String(`{"Statement":[{"Effect":"Maybe"}]}`)})
	wantErr[*types.MalformedPolicyDocumentException](t, err, "UpdateAssumeRolePolicy with a bad Effect")
	got, _ = e.client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("billing-worker")})
	if aws.ToString(got.Role.Description) != "new" || aws.ToInt32(got.Role.MaxSessionDuration) != 7200 || decode(t, got.Role.AssumeRolePolicyDocument) != newTrust {
		t.Fatalf("after updates: %+v", got.Role)
	}

	if _, err := e.client.TagRole(ctx, &awsiam.TagRoleInput{RoleName: aws.String("billing-worker"),
		Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String("dev")}}}); err != nil {
		t.Fatalf("TagRole: %v", err)
	}
	if _, err := e.client.UntagRole(ctx, &awsiam.UntagRoleInput{RoleName: aws.String("billing-worker"), TagKeys: []string{"team"}}); err != nil {
		t.Fatalf("UntagRole: %v", err)
	}
	tags, err := e.client.ListRoleTags(ctx, &awsiam.ListRoleTagsInput{RoleName: aws.String("billing-worker")})
	if err != nil || len(tags.Tags) != 1 || aws.ToString(tags.Tags[0].Key) != "env" {
		t.Fatalf("ListRoleTags = %+v, %v", tags, err)
	}

	if _, err := e.client.DeleteRole(ctx, &awsiam.DeleteRoleInput{RoleName: aws.String("billing-worker")}); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	_, err = e.client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("billing-worker")})
	wantErr[*types.NoSuchEntityException](t, err, "GetRole after delete")
}

func TestSDKPoliciesAttachAndDeleteConflict(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createRole(t, "worker")
	arn := e.createPolicy(t, "read-orders")
	if arn != "arn:aws:iam::000000000000:policy/read-orders" {
		t.Fatalf("policy ARN = %s", arn)
	}
	_, err := e.client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{PolicyName: aws.String("read-orders"), PolicyDocument: aws.String(readOrders)})
	wantErr[*types.EntityAlreadyExistsException](t, err, "CreatePolicy twice")

	if _, err := e.client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{RoleName: aws.String("worker"), PolicyArn: aws.String(arn)}); err != nil {
		t.Fatalf("AttachRolePolicy: %v", err)
	}
	lambdaBasic := "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
	if _, err := e.client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{RoleName: aws.String("worker"), PolicyArn: aws.String(lambdaBasic)}); err != nil {
		t.Fatalf("AttachRolePolicy of an AWS managed policy: %v", err)
	}
	_, err = e.client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{RoleName: aws.String("worker"),
		PolicyArn: aws.String("arn:aws:iam::000000000000:policy/missing")})
	wantErr[*types.NoSuchEntityException](t, err, "AttachRolePolicy of a missing policy")
	if _, err := e.client.PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{RoleName: aws.String("worker"),
		PolicyName: aws.String("inline"), PolicyDocument: aws.String(readOrders)}); err != nil {
		t.Fatalf("PutRolePolicy: %v", err)
	}
	_, err = e.client.PutRolePolicy(ctx, &awsiam.PutRolePolicyInput{RoleName: aws.String("worker"),
		PolicyName: aws.String("bad"), PolicyDocument: aws.String(`[]`)})
	wantErr[*types.MalformedPolicyDocumentException](t, err, "PutRolePolicy of a list")

	attached, err := e.client.ListAttachedRolePolicies(ctx, &awsiam.ListAttachedRolePoliciesInput{RoleName: aws.String("worker")})
	if err != nil || len(attached.AttachedPolicies) != 2 {
		t.Fatalf("ListAttachedRolePolicies = %+v, %v", attached, err)
	}
	inline, err := e.client.ListRolePolicies(ctx, &awsiam.ListRolePoliciesInput{RoleName: aws.String("worker")})
	if err != nil || len(inline.PolicyNames) != 1 || inline.PolicyNames[0] != "inline" {
		t.Fatalf("ListRolePolicies = %+v, %v", inline, err)
	}
	doc, err := e.client.GetRolePolicy(ctx, &awsiam.GetRolePolicyInput{RoleName: aws.String("worker"), PolicyName: aws.String("inline")})
	if err != nil || decode(t, doc.PolicyDocument) != readOrders || aws.ToString(doc.RoleName) != "worker" {
		t.Fatalf("GetRolePolicy = %+v, %v", doc, err)
	}
	_, err = e.client.GetRolePolicy(ctx, &awsiam.GetRolePolicyInput{RoleName: aws.String("worker"), PolicyName: aws.String("none")})
	wantErr[*types.NoSuchEntityException](t, err, "GetRolePolicy of a missing policy")

	p, err := e.client.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: aws.String(arn)})
	if err != nil || aws.ToInt32(p.Policy.AttachmentCount) != 1 || aws.ToString(p.Policy.DefaultVersionId) != "v1" {
		t.Fatalf("GetPolicy = %+v, %v", p, err)
	}
	entities, err := e.client.ListEntitiesForPolicy(ctx, &awsiam.ListEntitiesForPolicyInput{PolicyArn: aws.String(arn)})
	if err != nil || len(entities.PolicyRoles) != 1 || aws.ToString(entities.PolicyRoles[0].RoleName) != "worker" {
		t.Fatalf("ListEntitiesForPolicy = %+v, %v", entities, err)
	}

	_, err = e.client.DeletePolicy(ctx, &awsiam.DeletePolicyInput{PolicyArn: aws.String(arn)})
	wantErr[*types.DeleteConflictException](t, err, "DeletePolicy while attached")
	_, err = e.client.DeleteRole(ctx, &awsiam.DeleteRoleInput{RoleName: aws.String("worker")})
	wantErr[*types.DeleteConflictException](t, err, "DeleteRole with policies")

	if _, err := e.client.DetachRolePolicy(ctx, &awsiam.DetachRolePolicyInput{RoleName: aws.String("worker"), PolicyArn: aws.String(arn)}); err != nil {
		t.Fatalf("DetachRolePolicy: %v", err)
	}
	_, err = e.client.DetachRolePolicy(ctx, &awsiam.DetachRolePolicyInput{RoleName: aws.String("worker"), PolicyArn: aws.String(arn)})
	wantErr[*types.NoSuchEntityException](t, err, "DetachRolePolicy twice")
	if _, err := e.client.DetachRolePolicy(ctx, &awsiam.DetachRolePolicyInput{RoleName: aws.String("worker"), PolicyArn: aws.String(lambdaBasic)}); err != nil {
		t.Fatalf("DetachRolePolicy: %v", err)
	}
	if _, err := e.client.DeleteRolePolicy(ctx, &awsiam.DeleteRolePolicyInput{RoleName: aws.String("worker"), PolicyName: aws.String("inline")}); err != nil {
		t.Fatalf("DeleteRolePolicy: %v", err)
	}
	if _, err := e.client.DeleteRole(ctx, &awsiam.DeleteRoleInput{RoleName: aws.String("worker")}); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if _, err := e.client.DeletePolicy(ctx, &awsiam.DeletePolicyInput{PolicyArn: aws.String(arn)}); err != nil {
		t.Fatalf("DeletePolicy: %v", err)
	}
	_, err = e.client.DeletePolicy(ctx, &awsiam.DeletePolicyInput{PolicyArn: aws.String(lambdaBasic)})
	if err == nil {
		t.Fatal("DeletePolicy of an AWS managed policy succeeded")
	}
}

func TestSDKPolicyVersions(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	arn := e.createPolicy(t, "p")
	for i := 2; i <= 5; i++ {
		out, err := e.client.CreatePolicyVersion(ctx, &awsiam.CreatePolicyVersionInput{PolicyArn: aws.String(arn),
			PolicyDocument: aws.String(readOrders), SetAsDefault: i == 5})
		if err != nil {
			t.Fatalf("CreatePolicyVersion %d: %v", i, err)
		}
		if aws.ToString(out.PolicyVersion.VersionId) != "v"+strconv.Itoa(i) || out.PolicyVersion.IsDefaultVersion != (i == 5) {
			t.Fatalf("version = %+v", out.PolicyVersion)
		}
	}
	_, err := e.client.CreatePolicyVersion(ctx, &awsiam.CreatePolicyVersionInput{PolicyArn: aws.String(arn), PolicyDocument: aws.String(readOrders)})
	wantErr[*types.LimitExceededException](t, err, "a sixth version")
	_, err = e.client.DeletePolicyVersion(ctx, &awsiam.DeletePolicyVersionInput{PolicyArn: aws.String(arn), VersionId: aws.String("v5")})
	wantErr[*types.DeleteConflictException](t, err, "deleting the default version")
	_, err = e.client.DeletePolicy(ctx, &awsiam.DeletePolicyInput{PolicyArn: aws.String(arn)})
	wantErr[*types.DeleteConflictException](t, err, "DeletePolicy with versions")

	versions, err := e.client.ListPolicyVersions(ctx, &awsiam.ListPolicyVersionsInput{PolicyArn: aws.String(arn), MaxItems: aws.Int32(2)})
	if err != nil || len(versions.Versions) != 2 || !versions.IsTruncated || aws.ToString(versions.Versions[0].VersionId) != "v5" {
		t.Fatalf("ListPolicyVersions = %+v, %v", versions, err)
	}
	if _, err := e.client.SetDefaultPolicyVersion(ctx, &awsiam.SetDefaultPolicyVersionInput{PolicyArn: aws.String(arn), VersionId: aws.String("v2")}); err != nil {
		t.Fatalf("SetDefaultPolicyVersion: %v", err)
	}
	v, err := e.client.GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{PolicyArn: aws.String(arn), VersionId: aws.String("v2")})
	if err != nil || !v.PolicyVersion.IsDefaultVersion || decode(t, v.PolicyVersion.Document) != readOrders {
		t.Fatalf("GetPolicyVersion = %+v, %v", v, err)
	}
	_, err = e.client.GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{PolicyArn: aws.String(arn), VersionId: aws.String("v9")})
	wantErr[*types.NoSuchEntityException](t, err, "GetPolicyVersion of a missing version")
	big := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"` + repeat("x", 7000) + `"}]}`
	_, err = e.client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{PolicyName: aws.String("big"), PolicyDocument: aws.String(big)})
	wantErr[*types.LimitExceededException](t, err, "a policy over 6144 characters")
}

func repeat(s string, n int) string {
	b := make([]byte, 0, n*len(s))
	for range n {
		b = append(b, s...)
	}
	return string(b)
}

func TestSDKUsersGroupsAndAccessKeys(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, name := range []string{"ci", "dev"} {
		if _, err := e.client.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String(name)}); err != nil {
			t.Fatalf("CreateUser(%q): %v", name, err)
		}
	}
	if _, err := e.client.CreateGroup(ctx, &awsiam.CreateGroupInput{GroupName: aws.String("deployers")}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if _, err := e.client.AddUserToGroup(ctx, &awsiam.AddUserToGroupInput{GroupName: aws.String("deployers"), UserName: aws.String("ci")}); err != nil {
		t.Fatalf("AddUserToGroup: %v", err)
	}
	g, err := e.client.GetGroup(ctx, &awsiam.GetGroupInput{GroupName: aws.String("deployers")})
	if err != nil || len(g.Users) != 1 || aws.ToString(g.Users[0].UserName) != "ci" {
		t.Fatalf("GetGroup = %+v, %v", g, err)
	}
	groups, err := e.client.ListGroupsForUser(ctx, &awsiam.ListGroupsForUserInput{UserName: aws.String("ci")})
	if err != nil || len(groups.Groups) != 1 {
		t.Fatalf("ListGroupsForUser = %+v, %v", groups, err)
	}
	_, err = e.client.DeleteGroup(ctx, &awsiam.DeleteGroupInput{GroupName: aws.String("deployers")})
	wantErr[*types.DeleteConflictException](t, err, "DeleteGroup with members")
	_, err = e.client.DeleteUser(ctx, &awsiam.DeleteUserInput{UserName: aws.String("ci")})
	wantErr[*types.DeleteConflictException](t, err, "DeleteUser in a group")

	key, err := e.client.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("ci")})
	if err != nil {
		t.Fatalf("CreateAccessKey: %v", err)
	}
	if id := aws.ToString(key.AccessKey.AccessKeyId); len(id) != 20 || id[:4] != "AKIA" || len(aws.ToString(key.AccessKey.SecretAccessKey)) != 40 {
		t.Fatalf("access key = %+v", key.AccessKey)
	}
	// The key signs as the user: GetUser without a name is the caller.
	srvURL := *e.client.Options().BaseEndpoint
	asCI := newClient(srvURL, aws.ToString(key.AccessKey.AccessKeyId))
	me, err := asCI.GetUser(ctx, &awsiam.GetUserInput{})
	if err != nil || aws.ToString(me.User.UserName) != "ci" {
		t.Fatalf("GetUser as ci = %+v, %v", me, err)
	}
	if _, err := e.client.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("ci")}); err != nil {
		t.Fatalf("second CreateAccessKey: %v", err)
	}
	_, err = e.client.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("ci")})
	wantErr[*types.LimitExceededException](t, err, "a third access key")
	if _, err := e.client.UpdateAccessKey(ctx, &awsiam.UpdateAccessKeyInput{UserName: aws.String("ci"),
		AccessKeyId: key.AccessKey.AccessKeyId, Status: types.StatusTypeInactive}); err != nil {
		t.Fatalf("UpdateAccessKey: %v", err)
	}
	keys, err := e.client.ListAccessKeys(ctx, &awsiam.ListAccessKeysInput{UserName: aws.String("ci")})
	if err != nil || len(keys.AccessKeyMetadata) != 2 {
		t.Fatalf("ListAccessKeys = %+v, %v", keys, err)
	}
	last, err := e.client.GetAccessKeyLastUsed(ctx, &awsiam.GetAccessKeyLastUsedInput{AccessKeyId: key.AccessKey.AccessKeyId})
	if err != nil || aws.ToString(last.UserName) != "ci" {
		t.Fatalf("GetAccessKeyLastUsed = %+v, %v", last, err)
	}
	for _, k := range keys.AccessKeyMetadata {
		if _, err := e.client.DeleteAccessKey(ctx, &awsiam.DeleteAccessKeyInput{UserName: aws.String("ci"), AccessKeyId: k.AccessKeyId}); err != nil {
			t.Fatalf("DeleteAccessKey: %v", err)
		}
	}
	if _, err := e.client.RemoveUserFromGroup(ctx, &awsiam.RemoveUserFromGroupInput{GroupName: aws.String("deployers"), UserName: aws.String("ci")}); err != nil {
		t.Fatalf("RemoveUserFromGroup: %v", err)
	}
	if _, err := e.client.UpdateUser(ctx, &awsiam.UpdateUserInput{UserName: aws.String("ci"), NewUserName: aws.String("robot")}); err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	if _, err := e.client.DeleteUser(ctx, &awsiam.DeleteUserInput{UserName: aws.String("robot")}); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
	_, err = e.client.GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String("ci")})
	wantErr[*types.NoSuchEntityException](t, err, "GetUser of a renamed user")

	arn := e.createPolicy(t, "deploy")
	if _, err := e.client.AttachGroupPolicy(ctx, &awsiam.AttachGroupPolicyInput{GroupName: aws.String("deployers"), PolicyArn: aws.String(arn)}); err != nil {
		t.Fatalf("AttachGroupPolicy: %v", err)
	}
	if _, err := e.client.PutUserPolicy(ctx, &awsiam.PutUserPolicyInput{UserName: aws.String("dev"), PolicyName: aws.String("p"), PolicyDocument: aws.String(readOrders)}); err != nil {
		t.Fatalf("PutUserPolicy: %v", err)
	}
	if _, err := e.client.AttachUserPolicy(ctx, &awsiam.AttachUserPolicyInput{UserName: aws.String("dev"), PolicyArn: aws.String(arn)}); err != nil {
		t.Fatalf("AttachUserPolicy: %v", err)
	}
	up, err := e.client.ListUserPolicies(ctx, &awsiam.ListUserPoliciesInput{UserName: aws.String("dev")})
	if err != nil || len(up.PolicyNames) != 1 {
		t.Fatalf("ListUserPolicies = %+v, %v", up, err)
	}
	ua, err := e.client.ListAttachedUserPolicies(ctx, &awsiam.ListAttachedUserPoliciesInput{UserName: aws.String("dev")})
	if err != nil || len(ua.AttachedPolicies) != 1 {
		t.Fatalf("ListAttachedUserPolicies = %+v, %v", ua, err)
	}
	ga, err := e.client.ListAttachedGroupPolicies(ctx, &awsiam.ListAttachedGroupPoliciesInput{GroupName: aws.String("deployers")})
	if err != nil || len(ga.AttachedPolicies) != 1 {
		t.Fatalf("ListAttachedGroupPolicies = %+v, %v", ga, err)
	}
	if _, err := e.client.PutGroupPolicy(ctx, &awsiam.PutGroupPolicyInput{GroupName: aws.String("deployers"), PolicyName: aws.String("g"), PolicyDocument: aws.String(readOrders)}); err != nil {
		t.Fatalf("PutGroupPolicy: %v", err)
	}
	gp, err := e.client.GetGroupPolicy(ctx, &awsiam.GetGroupPolicyInput{GroupName: aws.String("deployers"), PolicyName: aws.String("g")})
	if err != nil || aws.ToString(gp.GroupName) != "deployers" {
		t.Fatalf("GetGroupPolicy = %+v, %v", gp, err)
	}
}

func TestSDKInstanceProfiles(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createRole(t, "ec2")
	e.createRole(t, "other")
	if _, err := e.client.CreateInstanceProfile(ctx, &awsiam.CreateInstanceProfileInput{InstanceProfileName: aws.String("web")}); err != nil {
		t.Fatalf("CreateInstanceProfile: %v", err)
	}
	if _, err := e.client.AddRoleToInstanceProfile(ctx, &awsiam.AddRoleToInstanceProfileInput{InstanceProfileName: aws.String("web"), RoleName: aws.String("ec2")}); err != nil {
		t.Fatalf("AddRoleToInstanceProfile: %v", err)
	}
	_, err := e.client.AddRoleToInstanceProfile(ctx, &awsiam.AddRoleToInstanceProfileInput{InstanceProfileName: aws.String("web"), RoleName: aws.String("other")})
	wantErr[*types.LimitExceededException](t, err, "a second role")
	profiles, err := e.client.ListInstanceProfilesForRole(ctx, &awsiam.ListInstanceProfilesForRoleInput{RoleName: aws.String("ec2")})
	if err != nil || len(profiles.InstanceProfiles) != 1 || len(profiles.InstanceProfiles[0].Roles) != 1 {
		t.Fatalf("ListInstanceProfilesForRole = %+v, %v", profiles, err)
	}
	_, err = e.client.DeleteRole(ctx, &awsiam.DeleteRoleInput{RoleName: aws.String("ec2")})
	wantErr[*types.DeleteConflictException](t, err, "DeleteRole in an instance profile")
	_, err = e.client.DeleteInstanceProfile(ctx, &awsiam.DeleteInstanceProfileInput{InstanceProfileName: aws.String("web")})
	wantErr[*types.DeleteConflictException](t, err, "DeleteInstanceProfile with a role")
	if _, err := e.client.RemoveRoleFromInstanceProfile(ctx, &awsiam.RemoveRoleFromInstanceProfileInput{InstanceProfileName: aws.String("web"), RoleName: aws.String("ec2")}); err != nil {
		t.Fatalf("RemoveRoleFromInstanceProfile: %v", err)
	}
	if _, err := e.client.DeleteInstanceProfile(ctx, &awsiam.DeleteInstanceProfileInput{InstanceProfileName: aws.String("web")}); err != nil {
		t.Fatalf("DeleteInstanceProfile: %v", err)
	}
	_, err = e.client.GetInstanceProfile(ctx, &awsiam.GetInstanceProfileInput{InstanceProfileName: aws.String("web")})
	wantErr[*types.NoSuchEntityException](t, err, "GetInstanceProfile after delete")
}

func TestSDKListPagination(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for i := range 7 {
		e.createRole(t, "role-"+strconv.Itoa(i))
	}
	var names []string
	p := awsiam.NewListRolesPaginator(e.client, &awsiam.ListRolesInput{MaxItems: aws.Int32(3)})
	pages := 0
	for p.HasMorePages() {
		out, err := p.NextPage(ctx)
		if err != nil {
			t.Fatalf("ListRoles: %v", err)
		}
		pages++
		for _, r := range out.Roles {
			names = append(names, aws.ToString(r.RoleName))
		}
	}
	if pages != 3 || len(names) != 7 || names[0] != "role-0" || names[6] != "role-6" {
		t.Fatalf("pages = %d, names = %v", pages, names)
	}
	_, err := e.client.ListRoles(ctx, &awsiam.ListRolesInput{MaxItems: aws.Int32(1001)})
	if err == nil {
		t.Fatal("MaxItems 1001 was accepted")
	}
	summary, err := e.client.GetAccountSummary(ctx, &awsiam.GetAccountSummaryInput{})
	if err != nil || summary.SummaryMap["Roles"] != 7 {
		t.Fatalf("GetAccountSummary = %+v, %v", summary, err)
	}
	policies, err := e.client.ListPolicies(ctx, &awsiam.ListPoliciesInput{Scope: types.PolicyScopeTypeLocal})
	if err != nil || len(policies.Policies) != 0 || policies.IsTruncated {
		t.Fatalf("ListPolicies = %+v, %v", policies, err)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.createRole(t, "kept")
	e.createRole(t, "dropped")
	arn := e.createPolicy(t, "p")
	if _, err := e.client.AttachRolePolicy(ctx, &awsiam.AttachRolePolicyInput{RoleName: aws.String("kept"), PolicyArn: aws.String(arn)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("u")}); err != nil {
		t.Fatal(err)
	}
	key, err := e.client.CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("u")})
	if err != nil {
		t.Fatal(err)
	}
	data, err := e.svc.Snapshot(func(name string) bool { return name != "role/dropped" })
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	other := newEnv(t)
	if err := other.svc.Restore(data, nil); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	attached, err := other.client.ListAttachedRolePolicies(ctx, &awsiam.ListAttachedRolePoliciesInput{RoleName: aws.String("kept")})
	if err != nil || len(attached.AttachedPolicies) != 1 {
		t.Fatalf("after restore: %+v, %v", attached, err)
	}
	_, err = other.client.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("dropped")})
	wantErr[*types.NoSuchEntityException](t, err, "a role not kept")
	if p, ok := other.svc.AccessKeyOwner(aws.ToString(key.AccessKey.AccessKeyId)); !ok || p.Name != "u" {
		t.Fatalf("AccessKeyOwner after restore = %+v, %v", p, ok)
	}
	if err := other.svc.Restore([]byte(`{"format":2}`), nil); err == nil {
		t.Fatal("Restore of format 2 succeeded")
	}
}
