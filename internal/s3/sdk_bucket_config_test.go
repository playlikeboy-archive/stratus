package s3_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

func TestSDKBucketPolicy(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "pol", s3.BucketOptions{})
	ctx := t.Context()
	bucket := aws.String("pol")
	_, err := e.client.GetBucketPolicy(ctx, &s3sdk.GetBucketPolicyInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchBucketPolicy")
	wantStatus(t, err, 404)
	_, err = e.client.GetBucketPolicyStatus(ctx, &s3sdk.GetBucketPolicyStatusInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchBucketPolicy")

	policy := `{"Version":"2012-10-17","Statement":[{"Sid":"Read","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pol/*"}]}`
	if _, err := e.client.PutBucketPolicy(ctx, &s3sdk.PutBucketPolicyInput{Bucket: bucket, Policy: aws.String(policy)}); err != nil {
		t.Fatalf("PutBucketPolicy: %v", err)
	}
	got, err := e.client.GetBucketPolicy(ctx, &s3sdk.GetBucketPolicyInput{Bucket: bucket})
	if err != nil || aws.ToString(got.Policy) != policy {
		t.Fatalf("GetBucketPolicy = %q, %v; want what was put", aws.ToString(got.Policy), err)
	}
	status, err := e.client.GetBucketPolicyStatus(ctx, &s3sdk.GetBucketPolicyStatusInput{Bucket: bucket})
	if err != nil || !aws.ToBool(status.PolicyStatus.IsPublic) {
		t.Fatalf("GetBucketPolicyStatus = %+v, %v; want public", status, err)
	}

	private := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111122223333:root"},"Action":"s3:*","Resource":"*"}}`
	if _, err := e.client.PutBucketPolicy(ctx, &s3sdk.PutBucketPolicyInput{Bucket: bucket, Policy: aws.String(private)}); err != nil {
		t.Fatal(err)
	}
	if status, _ = e.client.GetBucketPolicyStatus(ctx, &s3sdk.GetBucketPolicyStatusInput{Bucket: bucket}); aws.ToBool(status.PolicyStatus.IsPublic) {
		t.Error("a policy for one account is public")
	}

	for _, bad := range []string{"not json", `{"Version":"2012-10-17"}`, `[]`} {
		_, err = e.client.PutBucketPolicy(ctx, &s3sdk.PutBucketPolicyInput{Bucket: bucket, Policy: aws.String(bad)})
		wantAPIError(t, err, "MalformedPolicy")
		wantStatus(t, err, 400)
	}
	if got, _ = e.client.GetBucketPolicy(ctx, &s3sdk.GetBucketPolicyInput{Bucket: bucket}); aws.ToString(got.Policy) != private {
		t.Error("a refused policy replaced the stored one")
	}
	if _, err := e.client.DeleteBucketPolicy(ctx, &s3sdk.DeleteBucketPolicyInput{Bucket: bucket}); err != nil {
		t.Fatalf("DeleteBucketPolicy: %v", err)
	}
	_, err = e.client.GetBucketPolicy(ctx, &s3sdk.GetBucketPolicyInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchBucketPolicy")
}

func TestSDKBucketAndObjectACL(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "acl", s3.BucketOptions{})
	ctx := t.Context()
	bucket := aws.String("acl")

	got, err := e.client.GetBucketAcl(ctx, &s3sdk.GetBucketAclInput{Bucket: bucket})
	if err != nil || len(got.Grants) != 1 || got.Grants[0].Permission != types.PermissionFullControl ||
		got.Grants[0].Grantee.Type != types.TypeCanonicalUser || aws.ToString(got.Owner.ID) != "000000000000" ||
		aws.ToString(got.Grants[0].Grantee.ID) != "000000000000" {
		t.Fatalf("default bucket ACL = %+v, %v", got, err)
	}
	if _, err := e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket, ACL: types.BucketCannedACLPublicRead}); err != nil {
		t.Fatalf("PutBucketAcl canned: %v", err)
	}
	got, _ = e.client.GetBucketAcl(ctx, &s3sdk.GetBucketAclInput{Bucket: bucket})
	if len(got.Grants) != 2 || got.Grants[1].Grantee.Type != types.TypeGroup ||
		aws.ToString(got.Grants[1].Grantee.URI) != "http://acs.amazonaws.com/groups/global/AllUsers" || got.Grants[1].Permission != types.PermissionRead {
		t.Fatalf("public-read bucket ACL = %+v", got.Grants)
	}
	if _, err := e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket, AccessControlPolicy: &types.AccessControlPolicy{
		Owner: &types.Owner{ID: aws.String("000000000000")},
		Grants: []types.Grant{
			{Grantee: &types.Grantee{Type: types.TypeCanonicalUser, ID: aws.String("000000000000")}, Permission: types.PermissionFullControl},
			{Grantee: &types.Grantee{Type: types.TypeGroup, URI: aws.String("http://acs.amazonaws.com/groups/s3/LogDelivery")}, Permission: types.PermissionWrite},
		},
	}}); err != nil {
		t.Fatalf("PutBucketAcl body: %v", err)
	}
	got, _ = e.client.GetBucketAcl(ctx, &s3sdk.GetBucketAclInput{Bucket: bucket})
	if len(got.Grants) != 2 || got.Grants[1].Permission != types.PermissionWrite {
		t.Fatalf("body bucket ACL = %+v", got.Grants)
	}
	_, err = e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket, ACL: "bogus"})
	wantAPIError(t, err, "InvalidArgument")
	_, err = e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket, ACL: types.BucketCannedACLPrivate,
		GrantRead: aws.String(`uri="http://acs.amazonaws.com/groups/global/AllUsers"`)})
	wantAPIError(t, err, "InvalidRequest")
	_, err = e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket})
	wantAPIError(t, err, "MissingSecurityHeader")
	_, err = e.client.PutBucketAcl(ctx, &s3sdk.PutBucketAclInput{Bucket: bucket, AccessControlPolicy: &types.AccessControlPolicy{
		Grants: []types.Grant{{Grantee: &types.Grantee{Type: types.TypeGroup, URI: aws.String("x")}, Permission: "BOGUS"}}}})
	wantAPIError(t, err, "MalformedACLError")

	// Objects: a canned ACL on PutObject, then PutObjectAcl with grant headers.
	if _, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("o"), Body: strings.NewReader("x"),
		ACL: types.ObjectCannedACLPublicReadWrite}); err != nil {
		t.Fatalf("PutObject with ACL: %v", err)
	}
	obj, err := e.client.GetObjectAcl(ctx, &s3sdk.GetObjectAclInput{Bucket: bucket, Key: aws.String("o")})
	if err != nil || len(obj.Grants) != 3 {
		t.Fatalf("GetObjectAcl = %+v, %v", obj, err)
	}
	e.mustPut(t, "acl", "plain", "y")
	if obj, _ = e.client.GetObjectAcl(ctx, &s3sdk.GetObjectAclInput{Bucket: bucket, Key: aws.String("plain")}); len(obj.Grants) != 1 {
		t.Fatalf("default object ACL = %+v", obj.Grants)
	}
	if _, err := e.client.PutObjectAcl(ctx, &s3sdk.PutObjectAclInput{Bucket: bucket, Key: aws.String("plain"),
		GrantRead: aws.String(`id="abc123", uri="http://acs.amazonaws.com/groups/global/AuthenticatedUsers"`)}); err != nil {
		t.Fatalf("PutObjectAcl: %v", err)
	}
	obj, _ = e.client.GetObjectAcl(ctx, &s3sdk.GetObjectAclInput{Bucket: bucket, Key: aws.String("plain")})
	if len(obj.Grants) != 2 || aws.ToString(obj.Grants[0].Grantee.ID) != "abc123" ||
		aws.ToString(obj.Grants[1].Grantee.URI) != "http://acs.amazonaws.com/groups/global/AuthenticatedUsers" {
		t.Fatalf("object ACL from grant headers = %+v", obj.Grants)
	}
	_, err = e.client.GetObjectAcl(ctx, &s3sdk.GetObjectAclInput{Bucket: bucket, Key: aws.String("missing")})
	wantAPIError(t, err, "NoSuchKey")
	_, err = e.client.PutObjectAcl(ctx, &s3sdk.PutObjectAclInput{Bucket: bucket, Key: aws.String("plain"), VersionId: aws.String("nope"), ACL: types.ObjectCannedACLPrivate})
	wantAPIError(t, err, "NoSuchVersion")

	// CreateBucket accepts a canned ACL.
	if _, err := e.client.CreateBucket(ctx, &s3sdk.CreateBucketInput{Bucket: aws.String("acl2"), ACL: types.BucketCannedACLPublicRead}); err != nil {
		t.Fatalf("CreateBucket with ACL: %v", err)
	}
	if got, _ = e.client.GetBucketAcl(ctx, &s3sdk.GetBucketAclInput{Bucket: aws.String("acl2")}); len(got.Grants) != 2 {
		t.Fatalf("ACL of a bucket created public-read = %+v", got.Grants)
	}
}

func TestSDKEncryption(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "enc", s3.BucketOptions{})
	ctx := t.Context()
	bucket := aws.String("enc")

	got, err := e.client.GetBucketEncryption(ctx, &s3sdk.GetBucketEncryptionInput{Bucket: bucket})
	if err != nil || len(got.ServerSideEncryptionConfiguration.Rules) != 1 ||
		got.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm != types.ServerSideEncryptionAes256 {
		t.Fatalf("default encryption = %+v, %v; want SSE-S3", got, err)
	}
	put := e.mustPut(t, "enc", "default", "x")
	if put.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Errorf("PutObject echoes SSE %q, want AES256", put.ServerSideEncryption)
	}

	if _, err := e.client.PutBucketEncryption(ctx, &s3sdk.PutBucketEncryptionInput{Bucket: bucket,
		ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{Rules: []types.ServerSideEncryptionRule{{
			ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{
				SSEAlgorithm: types.ServerSideEncryptionAwsKms, KMSMasterKeyID: aws.String("alias/app")},
			BucketKeyEnabled: aws.Bool(true),
		}}}}); err != nil {
		t.Fatalf("PutBucketEncryption: %v", err)
	}
	got, _ = e.client.GetBucketEncryption(ctx, &s3sdk.GetBucketEncryptionInput{Bucket: bucket})
	rule := got.ServerSideEncryptionConfiguration.Rules[0]
	if rule.ApplyServerSideEncryptionByDefault.SSEAlgorithm != types.ServerSideEncryptionAwsKms ||
		aws.ToString(rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID) != "alias/app" || !aws.ToBool(rule.BucketKeyEnabled) {
		t.Fatalf("encryption after put = %+v", rule)
	}
	put = e.mustPut(t, "enc", "kms", "x")
	if put.ServerSideEncryption != types.ServerSideEncryptionAwsKms || aws.ToString(put.SSEKMSKeyId) != "alias/app" || !aws.ToBool(put.BucketKeyEnabled) {
		t.Errorf("PutObject under a KMS default = %+v", put)
	}

	// A request's own header wins, and is returned by HEAD and GET.
	if _, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("own"), Body: strings.NewReader("x"),
		ServerSideEncryption: types.ServerSideEncryptionAes256}); err != nil {
		t.Fatal(err)
	}
	head, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: bucket, Key: aws.String("own")})
	if err != nil || head.ServerSideEncryption != types.ServerSideEncryptionAes256 || head.SSEKMSKeyId != nil {
		t.Fatalf("HeadObject = %+v, %v", head, err)
	}
	_, err = e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("bad"), Body: strings.NewReader("x"),
		ServerSideEncryption: "rot13"})
	wantAPIError(t, err, "InvalidArgument")

	if _, err := e.client.DeleteBucketEncryption(ctx, &s3sdk.DeleteBucketEncryptionInput{Bucket: bucket}); err != nil {
		t.Fatalf("DeleteBucketEncryption: %v", err)
	}
	got, _ = e.client.GetBucketEncryption(ctx, &s3sdk.GetBucketEncryptionInput{Bucket: bucket})
	if got.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm != types.ServerSideEncryptionAes256 {
		t.Errorf("encryption after delete = %+v", got.ServerSideEncryptionConfiguration)
	}
	_, err = e.client.PutBucketEncryption(ctx, &s3sdk.PutBucketEncryptionInput{Bucket: bucket,
		ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{Rules: []types.ServerSideEncryptionRule{{
			ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{SSEAlgorithm: "nope"}}}}})
	wantAPIError(t, err, "MalformedXML")
}

func TestSDKStoredConfigurations(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "cfg", s3.BucketOptions{Versioning: true})
	ctx := t.Context()
	bucket := aws.String("cfg")

	// Public access block.
	_, err := e.client.GetPublicAccessBlock(ctx, &s3sdk.GetPublicAccessBlockInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchPublicAccessBlockConfiguration")
	pab := &types.PublicAccessBlockConfiguration{BlockPublicAcls: aws.Bool(true), IgnorePublicAcls: aws.Bool(true),
		BlockPublicPolicy: aws.Bool(false), RestrictPublicBuckets: aws.Bool(true)}
	if _, err := e.client.PutPublicAccessBlock(ctx, &s3sdk.PutPublicAccessBlockInput{Bucket: bucket, PublicAccessBlockConfiguration: pab}); err != nil {
		t.Fatalf("PutPublicAccessBlock: %v", err)
	}
	gotPAB, err := e.client.GetPublicAccessBlock(ctx, &s3sdk.GetPublicAccessBlockInput{Bucket: bucket})
	if g := gotPAB.PublicAccessBlockConfiguration; err != nil || !aws.ToBool(g.BlockPublicAcls) || !aws.ToBool(g.IgnorePublicAcls) ||
		g.BlockPublicPolicy == nil || aws.ToBool(g.BlockPublicPolicy) || !aws.ToBool(g.RestrictPublicBuckets) {
		t.Fatalf("GetPublicAccessBlock = %+v, %v", g, err)
	}
	if _, err := e.client.DeletePublicAccessBlock(ctx, &s3sdk.DeletePublicAccessBlockInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetPublicAccessBlock(ctx, &s3sdk.GetPublicAccessBlockInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchPublicAccessBlockConfiguration")

	// Ownership controls.
	_, err = e.client.GetBucketOwnershipControls(ctx, &s3sdk.GetBucketOwnershipControlsInput{Bucket: bucket})
	wantAPIError(t, err, "OwnershipControlsNotFoundError")
	if _, err := e.client.PutBucketOwnershipControls(ctx, &s3sdk.PutBucketOwnershipControlsInput{Bucket: bucket,
		OwnershipControls: &types.OwnershipControls{Rules: []types.OwnershipControlsRule{{ObjectOwnership: types.ObjectOwnershipBucketOwnerEnforced}}}}); err != nil {
		t.Fatalf("PutBucketOwnershipControls: %v", err)
	}
	oc, err := e.client.GetBucketOwnershipControls(ctx, &s3sdk.GetBucketOwnershipControlsInput{Bucket: bucket})
	if err != nil || oc.OwnershipControls.Rules[0].ObjectOwnership != types.ObjectOwnershipBucketOwnerEnforced {
		t.Fatalf("GetBucketOwnershipControls = %+v, %v", oc, err)
	}
	if _, err := e.client.DeleteBucketOwnershipControls(ctx, &s3sdk.DeleteBucketOwnershipControlsInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetBucketOwnershipControls(ctx, &s3sdk.GetBucketOwnershipControlsInput{Bucket: bucket})
	wantAPIError(t, err, "OwnershipControlsNotFoundError")
	// CreateBucket with an ObjectOwnership sets the controls.
	if _, err := e.client.CreateBucket(ctx, &s3sdk.CreateBucketInput{Bucket: aws.String("owned"), ObjectOwnership: types.ObjectOwnershipBucketOwnerPreferred}); err != nil {
		t.Fatal(err)
	}
	if oc, err = e.client.GetBucketOwnershipControls(ctx, &s3sdk.GetBucketOwnershipControlsInput{Bucket: aws.String("owned")}); err != nil ||
		oc.OwnershipControls.Rules[0].ObjectOwnership != types.ObjectOwnershipBucketOwnerPreferred {
		t.Fatalf("controls of a bucket created with ObjectOwnership = %+v, %v", oc, err)
	}

	// Website.
	_, err = e.client.GetBucketWebsite(ctx, &s3sdk.GetBucketWebsiteInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchWebsiteConfiguration")
	site := &types.WebsiteConfiguration{IndexDocument: &types.IndexDocument{Suffix: aws.String("index.html")},
		ErrorDocument: &types.ErrorDocument{Key: aws.String("404.html")},
		RoutingRules: []types.RoutingRule{{
			Condition: &types.Condition{KeyPrefixEquals: aws.String("docs/")},
			Redirect:  &types.Redirect{ReplaceKeyPrefixWith: aws.String("documents/")},
		}}}
	if _, err := e.client.PutBucketWebsite(ctx, &s3sdk.PutBucketWebsiteInput{Bucket: bucket, WebsiteConfiguration: site}); err != nil {
		t.Fatalf("PutBucketWebsite: %v", err)
	}
	gotSite, err := e.client.GetBucketWebsite(ctx, &s3sdk.GetBucketWebsiteInput{Bucket: bucket})
	if err != nil || aws.ToString(gotSite.IndexDocument.Suffix) != "index.html" || aws.ToString(gotSite.ErrorDocument.Key) != "404.html" ||
		len(gotSite.RoutingRules) != 1 || aws.ToString(gotSite.RoutingRules[0].Redirect.ReplaceKeyPrefixWith) != "documents/" ||
		aws.ToString(gotSite.RoutingRules[0].Condition.KeyPrefixEquals) != "docs/" {
		t.Fatalf("GetBucketWebsite = %+v, %v", gotSite, err)
	}
	_, err = e.client.PutBucketWebsite(ctx, &s3sdk.PutBucketWebsiteInput{Bucket: bucket, WebsiteConfiguration: &types.WebsiteConfiguration{}})
	wantAPIError(t, err, "InvalidArgument")
	if _, err := e.client.PutBucketWebsite(ctx, &s3sdk.PutBucketWebsiteInput{Bucket: bucket, WebsiteConfiguration: &types.WebsiteConfiguration{
		RedirectAllRequestsTo: &types.RedirectAllRequestsTo{HostName: aws.String("example.com"), Protocol: types.ProtocolHttps}}}); err != nil {
		t.Fatal(err)
	}
	if gotSite, _ = e.client.GetBucketWebsite(ctx, &s3sdk.GetBucketWebsiteInput{Bucket: bucket}); gotSite.RedirectAllRequestsTo == nil ||
		aws.ToString(gotSite.RedirectAllRequestsTo.HostName) != "example.com" || gotSite.IndexDocument != nil {
		t.Fatalf("redirect website = %+v", gotSite)
	}
	if _, err := e.client.DeleteBucketWebsite(ctx, &s3sdk.DeleteBucketWebsiteInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetBucketWebsite(ctx, &s3sdk.GetBucketWebsiteInput{Bucket: bucket})
	wantAPIError(t, err, "NoSuchWebsiteConfiguration")

	// Logging: empty until set.
	lg, err := e.client.GetBucketLogging(ctx, &s3sdk.GetBucketLoggingInput{Bucket: bucket})
	if err != nil || lg.LoggingEnabled != nil {
		t.Fatalf("default GetBucketLogging = %+v, %v", lg, err)
	}
	if _, err := e.client.PutBucketLogging(ctx, &s3sdk.PutBucketLoggingInput{Bucket: bucket, BucketLoggingStatus: &types.BucketLoggingStatus{
		LoggingEnabled: &types.LoggingEnabled{TargetBucket: aws.String("logs"), TargetPrefix: aws.String("cfg/")}}}); err != nil {
		t.Fatalf("PutBucketLogging: %v", err)
	}
	if lg, _ = e.client.GetBucketLogging(ctx, &s3sdk.GetBucketLoggingInput{Bucket: bucket}); lg.LoggingEnabled == nil ||
		aws.ToString(lg.LoggingEnabled.TargetBucket) != "logs" || aws.ToString(lg.LoggingEnabled.TargetPrefix) != "cfg/" {
		t.Fatalf("GetBucketLogging = %+v", lg)
	}

	// Request payment and accelerate have defaults.
	rp, err := e.client.GetBucketRequestPayment(ctx, &s3sdk.GetBucketRequestPaymentInput{Bucket: bucket})
	if err != nil || rp.Payer != types.PayerBucketOwner {
		t.Fatalf("default request payment = %+v, %v", rp, err)
	}
	if _, err := e.client.PutBucketRequestPayment(ctx, &s3sdk.PutBucketRequestPaymentInput{Bucket: bucket,
		RequestPaymentConfiguration: &types.RequestPaymentConfiguration{Payer: types.PayerRequester}}); err != nil {
		t.Fatal(err)
	}
	if rp, _ = e.client.GetBucketRequestPayment(ctx, &s3sdk.GetBucketRequestPaymentInput{Bucket: bucket}); rp.Payer != types.PayerRequester {
		t.Fatalf("request payment = %+v", rp)
	}
	acc, err := e.client.GetBucketAccelerateConfiguration(ctx, &s3sdk.GetBucketAccelerateConfigurationInput{Bucket: bucket})
	if err != nil || acc.Status != "" {
		t.Fatalf("default accelerate = %+v, %v", acc, err)
	}
	if _, err := e.client.PutBucketAccelerateConfiguration(ctx, &s3sdk.PutBucketAccelerateConfigurationInput{Bucket: bucket,
		AccelerateConfiguration: &types.AccelerateConfiguration{Status: types.BucketAccelerateStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	if acc, _ = e.client.GetBucketAccelerateConfiguration(ctx, &s3sdk.GetBucketAccelerateConfigurationInput{Bucket: bucket}); acc.Status != types.BucketAccelerateStatusEnabled {
		t.Fatalf("accelerate = %+v", acc)
	}

	// Replication needs versioning.
	_, err = e.client.GetBucketReplication(ctx, &s3sdk.GetBucketReplicationInput{Bucket: bucket})
	wantAPIError(t, err, "ReplicationConfigurationNotFoundError")
	repl := &types.ReplicationConfiguration{Role: aws.String("arn:aws:iam::000000000000:role/repl"), Rules: []types.ReplicationRule{{
		ID: aws.String("all"), Status: types.ReplicationRuleStatusEnabled, Priority: aws.Int32(1),
		Filter:                  &types.ReplicationRuleFilter{Prefix: aws.String("")},
		DeleteMarkerReplication: &types.DeleteMarkerReplication{Status: types.DeleteMarkerReplicationStatusDisabled},
		Destination:             &types.Destination{Bucket: aws.String("arn:aws:s3:::dest"), StorageClass: types.StorageClassStandardIa},
	}}}
	if _, err := e.client.PutBucketReplication(ctx, &s3sdk.PutBucketReplicationInput{Bucket: bucket, ReplicationConfiguration: repl}); err != nil {
		t.Fatalf("PutBucketReplication: %v", err)
	}
	gr, err := e.client.GetBucketReplication(ctx, &s3sdk.GetBucketReplicationInput{Bucket: bucket})
	if err != nil || aws.ToString(gr.ReplicationConfiguration.Role) != aws.ToString(repl.Role) ||
		aws.ToString(gr.ReplicationConfiguration.Rules[0].Destination.Bucket) != "arn:aws:s3:::dest" ||
		gr.ReplicationConfiguration.Rules[0].Destination.StorageClass != types.StorageClassStandardIa ||
		gr.ReplicationConfiguration.Rules[0].Status != types.ReplicationRuleStatusEnabled {
		t.Fatalf("GetBucketReplication = %+v, %v", gr, err)
	}
	e.mustCreateBucket(t, "unversioned", s3.BucketOptions{})
	_, err = e.client.PutBucketReplication(ctx, &s3sdk.PutBucketReplicationInput{Bucket: aws.String("unversioned"), ReplicationConfiguration: repl})
	wantAPIError(t, err, "InvalidRequest")
	if _, err := e.client.DeleteBucketReplication(ctx, &s3sdk.DeleteBucketReplicationInput{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetBucketReplication(ctx, &s3sdk.GetBucketReplicationInput{Bucket: bucket})
	wantAPIError(t, err, "ReplicationConfigurationNotFoundError")

	// A missing bucket is NoSuchBucket for all of them.
	_, err = e.client.GetBucketWebsite(ctx, &s3sdk.GetBucketWebsiteInput{Bucket: aws.String("missing")})
	wantAPIError(t, err, "NoSuchBucket")
}

func TestSDKIDConfigurations(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "ids", s3.BucketOptions{})
	ctx := t.Context()
	bucket := aws.String("ids")

	_, err := e.client.GetBucketMetricsConfiguration(ctx, &s3sdk.GetBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String("m1")})
	wantAPIError(t, err, "NoSuchConfiguration")
	for _, id := range []string{"b", "a"} {
		if _, err := e.client.PutBucketMetricsConfiguration(ctx, &s3sdk.PutBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String(id),
			MetricsConfiguration: &types.MetricsConfiguration{Id: aws.String(id), Filter: &types.MetricsFilterMemberPrefix{Value: "logs/" + id}}}); err != nil {
			t.Fatalf("PutBucketMetricsConfiguration: %v", err)
		}
	}
	got, err := e.client.GetBucketMetricsConfiguration(ctx, &s3sdk.GetBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String("a")})
	if err != nil || aws.ToString(got.MetricsConfiguration.Id) != "a" {
		t.Fatalf("GetBucketMetricsConfiguration = %+v, %v", got, err)
	}
	if p, ok := got.MetricsConfiguration.Filter.(*types.MetricsFilterMemberPrefix); !ok || p.Value != "logs/a" {
		t.Errorf("filter = %#v", got.MetricsConfiguration.Filter)
	}
	list, err := e.client.ListBucketMetricsConfigurations(ctx, &s3sdk.ListBucketMetricsConfigurationsInput{Bucket: bucket})
	if err != nil || len(list.MetricsConfigurationList) != 2 || aws.ToString(list.MetricsConfigurationList[0].Id) != "a" || aws.ToBool(list.IsTruncated) {
		t.Fatalf("ListBucketMetricsConfigurations = %+v, %v", list, err)
	}
	_, err = e.client.PutBucketMetricsConfiguration(ctx, &s3sdk.PutBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String("x"),
		MetricsConfiguration: &types.MetricsConfiguration{Id: aws.String("other")}})
	wantAPIError(t, err, "InvalidArgument")
	if _, err := e.client.DeleteBucketMetricsConfiguration(ctx, &s3sdk.DeleteBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String("a")}); err != nil {
		t.Fatal(err)
	}
	_, err = e.client.DeleteBucketMetricsConfiguration(ctx, &s3sdk.DeleteBucketMetricsConfigurationInput{Bucket: bucket, Id: aws.String("a")})
	wantAPIError(t, err, "NoSuchConfiguration")

	if _, err := e.client.PutBucketAnalyticsConfiguration(ctx, &s3sdk.PutBucketAnalyticsConfigurationInput{Bucket: bucket, Id: aws.String("an"),
		AnalyticsConfiguration: &types.AnalyticsConfiguration{Id: aws.String("an"), StorageClassAnalysis: &types.StorageClassAnalysis{}}}); err != nil {
		t.Fatalf("PutBucketAnalyticsConfiguration: %v", err)
	}
	al, err := e.client.ListBucketAnalyticsConfigurations(ctx, &s3sdk.ListBucketAnalyticsConfigurationsInput{Bucket: bucket})
	if err != nil || len(al.AnalyticsConfigurationList) != 1 {
		t.Fatalf("ListBucketAnalyticsConfigurations = %+v, %v", al, err)
	}
	if _, err := e.client.PutBucketInventoryConfiguration(ctx, &s3sdk.PutBucketInventoryConfigurationInput{Bucket: bucket, Id: aws.String("inv"),
		InventoryConfiguration: &types.InventoryConfiguration{Id: aws.String("inv"), IsEnabled: aws.Bool(true),
			IncludedObjectVersions: types.InventoryIncludedObjectVersionsAll,
			Schedule:               &types.InventorySchedule{Frequency: types.InventoryFrequencyDaily},
			Destination: &types.InventoryDestination{S3BucketDestination: &types.InventoryS3BucketDestination{
				Bucket: aws.String("arn:aws:s3:::dest"), Format: types.InventoryFormatCsv}}}}); err != nil {
		t.Fatalf("PutBucketInventoryConfiguration: %v", err)
	}
	inv, err := e.client.GetBucketInventoryConfiguration(ctx, &s3sdk.GetBucketInventoryConfigurationInput{Bucket: bucket, Id: aws.String("inv")})
	if err != nil || inv.InventoryConfiguration.Schedule.Frequency != types.InventoryFrequencyDaily ||
		aws.ToString(inv.InventoryConfiguration.Destination.S3BucketDestination.Bucket) != "arn:aws:s3:::dest" {
		t.Fatalf("GetBucketInventoryConfiguration = %+v, %v", inv, err)
	}
	if _, err := e.client.PutBucketIntelligentTieringConfiguration(ctx, &s3sdk.PutBucketIntelligentTieringConfigurationInput{Bucket: bucket, Id: aws.String("it"),
		IntelligentTieringConfiguration: &types.IntelligentTieringConfiguration{Id: aws.String("it"), Status: types.IntelligentTieringStatusEnabled,
			Tierings: []types.Tiering{{AccessTier: types.IntelligentTieringAccessTierArchiveAccess, Days: aws.Int32(90)}}}}); err != nil {
		t.Fatalf("PutBucketIntelligentTieringConfiguration: %v", err)
	}
	it, err := e.client.ListBucketIntelligentTieringConfigurations(ctx, &s3sdk.ListBucketIntelligentTieringConfigurationsInput{Bucket: bucket})
	if err != nil || len(it.IntelligentTieringConfigurationList) != 1 || aws.ToInt32(it.IntelligentTieringConfigurationList[0].Tierings[0].Days) != 90 {
		t.Fatalf("ListBucketIntelligentTieringConfigurations = %+v, %v", it, err)
	}
}

func TestConfigurationsNeedTheRightMethod(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "mmm", s3.BucketOptions{})
	for _, path := range []string{"/mmm?logging", "/mmm?accelerate", "/mmm?policyStatus", "/mmm?acl"} {
		if status, _, body := raw(t, e, http.MethodDelete, path, "", nil); status != http.StatusMethodNotAllowed {
			t.Errorf("DELETE %s: %d %s", path, status, body)
		}
	}
}
