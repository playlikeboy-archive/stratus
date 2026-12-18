package s3_test

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

func lockedBucket(t *testing.T, e *env, name string) {
	t.Helper()
	if _, err := e.client.CreateBucket(t.Context(), &s3sdk.CreateBucketInput{Bucket: aws.String(name), ObjectLockEnabledForBucket: aws.Bool(true)}); err != nil {
		t.Fatalf("CreateBucket with object lock: %v", err)
	}
}

func TestSDKObjectLockConfiguration(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "plain", s3.BucketOptions{})
	_, err := e.client.GetObjectLockConfiguration(ctx, &s3sdk.GetObjectLockConfigurationInput{Bucket: aws.String("plain")})
	wantAPIError(t, err, "ObjectLockConfigurationNotFoundError")
	wantStatus(t, err, 404)

	cfg := &types.ObjectLockConfiguration{ObjectLockEnabled: types.ObjectLockEnabledEnabled, Rule: &types.ObjectLockRule{
		DefaultRetention: &types.DefaultRetention{Mode: types.ObjectLockRetentionModeGovernance, Days: aws.Int32(3)}}}
	// Needs versioning, as in AWS.
	_, err = e.client.PutObjectLockConfiguration(ctx, &s3sdk.PutObjectLockConfigurationInput{Bucket: aws.String("plain"), ObjectLockConfiguration: cfg})
	wantAPIError(t, err, "InvalidBucketState")
	wantStatus(t, err, 409)
	if _, err := e.client.PutBucketVersioning(ctx, &s3sdk.PutBucketVersioningInput{Bucket: aws.String("plain"),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.PutObjectLockConfiguration(ctx, &s3sdk.PutObjectLockConfigurationInput{Bucket: aws.String("plain"), ObjectLockConfiguration: cfg}); err != nil {
		t.Fatalf("PutObjectLockConfiguration: %v", err)
	}
	got, err := e.client.GetObjectLockConfiguration(ctx, &s3sdk.GetObjectLockConfigurationInput{Bucket: aws.String("plain")})
	if err != nil || got.ObjectLockConfiguration.ObjectLockEnabled != types.ObjectLockEnabledEnabled ||
		got.ObjectLockConfiguration.Rule.DefaultRetention.Mode != types.ObjectLockRetentionModeGovernance ||
		aws.ToInt32(got.ObjectLockConfiguration.Rule.DefaultRetention.Days) != 3 || got.ObjectLockConfiguration.Rule.DefaultRetention.Years != nil {
		t.Fatalf("GetObjectLockConfiguration = %+v, %v", got, err)
	}
	// With a lock the versioning can no longer be suspended.
	_, err = e.client.PutBucketVersioning(ctx, &s3sdk.PutBucketVersioningInput{Bucket: aws.String("plain"),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusSuspended}})
	wantAPIError(t, err, "InvalidBucketState")

	_, err = e.client.PutObjectLockConfiguration(ctx, &s3sdk.PutObjectLockConfigurationInput{Bucket: aws.String("plain"),
		ObjectLockConfiguration: &types.ObjectLockConfiguration{ObjectLockEnabled: types.ObjectLockEnabledEnabled, Rule: &types.ObjectLockRule{
			DefaultRetention: &types.DefaultRetention{Mode: types.ObjectLockRetentionModeGovernance, Days: aws.Int32(1), Years: aws.Int32(1)}}}})
	wantAPIError(t, err, "MalformedXML")

	// A bucket created with the lock is versioned.
	lockedBucket(t, e, "born-locked")
	v, _ := e.client.GetBucketVersioning(ctx, &s3sdk.GetBucketVersioningInput{Bucket: aws.String("born-locked")})
	if v.Status != types.BucketVersioningStatusEnabled {
		t.Errorf("versioning of a bucket created with object lock = %q", v.Status)
	}
	got, err = e.client.GetObjectLockConfiguration(ctx, &s3sdk.GetObjectLockConfigurationInput{Bucket: aws.String("born-locked")})
	if err != nil || got.ObjectLockConfiguration.ObjectLockEnabled != types.ObjectLockEnabledEnabled || got.ObjectLockConfiguration.Rule != nil {
		t.Fatalf("lock of a new bucket = %+v, %v", got, err)
	}
}

func TestSDKRetentionBlocksDeletingAVersion(t *testing.T) {
	fake := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := start(t, fake)
	ctx := t.Context()
	lockedBucket(t, e, "vault")
	bucket := aws.String("vault")
	until := fake.Now().Add(24 * time.Hour)

	gov, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("gov"), Body: strings.NewReader("g"),
		ObjectLockMode: types.ObjectLockModeGovernance, ObjectLockRetainUntilDate: aws.Time(until)})
	if err != nil {
		t.Fatalf("PutObject with retention: %v", err)
	}
	head, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: bucket, Key: aws.String("gov")})
	if err != nil || head.ObjectLockMode != types.ObjectLockModeGovernance || !aws.ToTime(head.ObjectLockRetainUntilDate).Equal(until) {
		t.Fatalf("HeadObject = %+v, %v", head, err)
	}
	ret, err := e.client.GetObjectRetention(ctx, &s3sdk.GetObjectRetentionInput{Bucket: bucket, Key: aws.String("gov"), VersionId: gov.VersionId})
	if err != nil || ret.Retention.Mode != types.ObjectLockRetentionModeGovernance || !aws.ToTime(ret.Retention.RetainUntilDate).Equal(until) {
		t.Fatalf("GetObjectRetention = %+v, %v", ret, err)
	}

	// Deleting the version is refused; a plain delete only adds a marker.
	_, err = e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("gov"), VersionId: gov.VersionId})
	wantAPIError(t, err, "AccessDenied")
	wantStatus(t, err, 403)
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("gov")}); err != nil {
		t.Fatalf("DeleteObject without a version: %v", err)
	}
	// DeleteObjects reports it per object.
	many, err := e.client.DeleteObjects(ctx, &s3sdk.DeleteObjectsInput{Bucket: bucket, Delete: &types.Delete{
		Objects: []types.ObjectIdentifier{{Key: aws.String("gov"), VersionId: gov.VersionId}}}})
	if err != nil || len(many.Errors) != 1 || aws.ToString(many.Errors[0].Code) != "AccessDenied" {
		t.Fatalf("DeleteObjects = %+v, %v", many, err)
	}
	// Governance gives way to the bypass header.
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("gov"), VersionId: gov.VersionId,
		BypassGovernanceRetention: aws.Bool(true)}); err != nil {
		t.Fatalf("DeleteObject with bypass: %v", err)
	}

	// Compliance does not.
	comp := e.mustPut(t, "vault", "comp", "c")
	if _, err := e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId,
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeCompliance, RetainUntilDate: aws.Time(until)}}); err != nil {
		t.Fatalf("PutObjectRetention: %v", err)
	}
	_, err = e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId, BypassGovernanceRetention: aws.Bool(true)})
	wantAPIError(t, err, "AccessDenied")
	// It can be extended, never shortened or removed.
	if _, err := e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId,
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeCompliance, RetainUntilDate: aws.Time(until.Add(time.Hour))}}); err != nil {
		t.Fatalf("extending compliance retention: %v", err)
	}
	_, err = e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId,
		BypassGovernanceRetention: aws.Bool(true),
		Retention:                 &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeCompliance, RetainUntilDate: aws.Time(until.Add(-time.Hour))}})
	wantAPIError(t, err, "AccessDenied")
	_, err = e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId,
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: aws.Time(until.Add(48 * time.Hour))}})
	wantAPIError(t, err, "AccessDenied")
	_, err = e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId,
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: aws.Time(fake.Now().Add(-time.Hour))}})
	wantAPIError(t, err, "InvalidArgument")

	// Once the period has passed the version can go.
	fake.Advance(26 * time.Hour)
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("comp"), VersionId: comp.VersionId}); err != nil {
		t.Fatalf("DeleteObject after the retention period: %v", err)
	}
}

func TestSDKLegalHoldAndDefaultRetention(t *testing.T) {
	fake := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := start(t, fake)
	ctx := t.Context()
	lockedBucket(t, e, "hold")
	bucket := aws.String("hold")
	if _, err := e.client.PutObjectLockConfiguration(ctx, &s3sdk.PutObjectLockConfigurationInput{Bucket: bucket,
		ObjectLockConfiguration: &types.ObjectLockConfiguration{ObjectLockEnabled: types.ObjectLockEnabledEnabled, Rule: &types.ObjectLockRule{
			DefaultRetention: &types.DefaultRetention{Mode: types.ObjectLockRetentionModeGovernance, Days: aws.Int32(2)}}}}); err != nil {
		t.Fatal(err)
	}

	// The bucket's default retention is applied to a new version.
	put := e.mustPut(t, "hold", "k", "x")
	ret, err := e.client.GetObjectRetention(ctx, &s3sdk.GetObjectRetentionInput{Bucket: bucket, Key: aws.String("k")})
	if err != nil || ret.Retention.Mode != types.ObjectLockRetentionModeGovernance ||
		!aws.ToTime(ret.Retention.RetainUntilDate).Equal(fake.Now().AddDate(0, 0, 2)) {
		t.Fatalf("default retention = %+v, %v", ret, err)
	}
	// An object with no retention has none to read.
	_, err = e.client.GetObjectLegalHold(ctx, &s3sdk.GetObjectLegalHoldInput{Bucket: bucket, Key: aws.String("k")})
	wantAPIError(t, err, "NoSuchObjectLockConfiguration")

	// Legal hold blocks deletion even without retention, and even with the bypass.
	fake.Advance(72 * time.Hour)
	if _, err := e.client.PutObjectLegalHold(ctx, &s3sdk.PutObjectLegalHoldInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId,
		LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOn}}); err != nil {
		t.Fatalf("PutObjectLegalHold: %v", err)
	}
	lh, err := e.client.GetObjectLegalHold(ctx, &s3sdk.GetObjectLegalHoldInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId})
	if err != nil || lh.LegalHold.Status != types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("GetObjectLegalHold = %+v, %v", lh, err)
	}
	get, _ := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: bucket, Key: aws.String("k")})
	if get.ObjectLockLegalHoldStatus != types.ObjectLockLegalHoldStatusOn {
		t.Errorf("HeadObject legal hold = %q", get.ObjectLockLegalHoldStatus)
	}
	_, err = e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId, BypassGovernanceRetention: aws.Bool(true)})
	wantAPIError(t, err, "AccessDenied")
	if _, err := e.client.PutObjectLegalHold(ctx, &s3sdk.PutObjectLegalHoldInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId,
		LegalHold: &types.ObjectLockLegalHold{Status: types.ObjectLockLegalHoldStatusOff}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId}); err != nil {
		t.Fatalf("DeleteObject after the hold was lifted: %v", err)
	}

	// A legal hold in the PutObject request; and a bucket without lock refuses both.
	if _, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("held"), Body: strings.NewReader("x"),
		ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn}); err != nil {
		t.Fatalf("PutObject with a legal hold: %v", err)
	}
	if lh, err = e.client.GetObjectLegalHold(ctx, &s3sdk.GetObjectLegalHoldInput{Bucket: bucket, Key: aws.String("held")}); err != nil ||
		lh.LegalHold.Status != types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("legal hold from PutObject = %+v, %v", lh, err)
	}
	e.mustCreateBucket(t, "nolock", s3.BucketOptions{Versioning: true})
	_, err = e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: aws.String("nolock"), Key: aws.String("k"), Body: strings.NewReader("x"),
		ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn})
	wantAPIError(t, err, "InvalidRequest")
	e.mustPut(t, "nolock", "k", "x")
	_, err = e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: aws.String("nolock"), Key: aws.String("k"),
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: aws.Time(fake.Now().Add(time.Hour))}})
	wantAPIError(t, err, "InvalidRequest")
	_, err = e.client.GetObjectRetention(ctx, &s3sdk.GetObjectRetentionInput{Bucket: aws.String("nolock"), Key: aws.String("k")})
	wantAPIError(t, err, "InvalidRequest")
}

func TestSDKGovernanceRetentionCanBeShortenedWithTheBypass(t *testing.T) {
	fake := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := start(t, fake)
	ctx := t.Context()
	lockedBucket(t, e, "gov")
	put := e.mustPut(t, "gov", "k", "x")
	set := func(until time.Time, bypass bool) error {
		_, err := e.client.PutObjectRetention(ctx, &s3sdk.PutObjectRetentionInput{Bucket: aws.String("gov"), Key: aws.String("k"), VersionId: put.VersionId,
			BypassGovernanceRetention: aws.Bool(bypass),
			Retention:                 &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeGovernance, RetainUntilDate: aws.Time(until)}})
		return err
	}
	if err := set(fake.Now().Add(48*time.Hour), false); err != nil {
		t.Fatal(err)
	}
	wantAPIError(t, set(fake.Now().Add(24*time.Hour), false), "AccessDenied")
	if err := set(fake.Now().Add(24*time.Hour), true); err != nil {
		t.Fatalf("shortening with the bypass: %v", err)
	}
}

func TestMultipartAndCopyCarryEncryptionACLAndLock(t *testing.T) {
	fake := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	e := start(t, fake)
	ctx := t.Context()
	lockedBucket(t, e, "mpul")
	bucket := aws.String("mpul")
	until := fake.Now().Add(time.Hour)

	created, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{Bucket: bucket, Key: aws.String("big"),
		ServerSideEncryption: types.ServerSideEncryptionAwsKms, SSEKMSKeyId: aws.String("key-1"),
		ACL: types.ObjectCannedACLPublicRead, ObjectLockMode: types.ObjectLockModeCompliance, ObjectLockRetainUntilDate: aws.Time(until)})
	if err != nil || created.ServerSideEncryption != types.ServerSideEncryptionAwsKms {
		t.Fatalf("CreateMultipartUpload = %+v, %v", created, err)
	}
	parts := uploadParts(t, e, "mpul", "big", aws.ToString(created.UploadId), bytes.Repeat([]byte{'a'}, 5*mib), []byte("tail"))
	done, err := e.client.CompleteMultipartUpload(ctx, &s3sdk.CompleteMultipartUploadInput{Bucket: bucket, Key: aws.String("big"),
		UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if err != nil || done.ServerSideEncryption != types.ServerSideEncryptionAwsKms {
		t.Fatalf("CompleteMultipartUpload = %+v, %v", done, err)
	}
	head, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: bucket, Key: aws.String("big")})
	if err != nil || aws.ToString(head.SSEKMSKeyId) != "key-1" || head.ObjectLockMode != types.ObjectLockModeCompliance {
		t.Fatalf("HeadObject = %+v, %v", head, err)
	}
	acl, _ := e.client.GetObjectAcl(ctx, &s3sdk.GetObjectAclInput{Bucket: bucket, Key: aws.String("big")})
	if len(acl.Grants) != 2 {
		t.Errorf("ACL of the completed upload = %+v", acl.Grants)
	}
	_, err = e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("big"), VersionId: done.VersionId})
	wantAPIError(t, err, "AccessDenied")

	// A copy takes the request's settings, not the source's.
	cp, err := e.client.CopyObject(ctx, &s3sdk.CopyObjectInput{Bucket: bucket, Key: aws.String("copy"), CopySource: aws.String("mpul/big"),
		ServerSideEncryption: types.ServerSideEncryptionAes256})
	if err != nil || cp.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("CopyObject = %+v, %v", cp, err)
	}
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("copy"), VersionId: cp.VersionId}); err != nil {
		t.Errorf("a copy does not inherit the source's lock: %v", err)
	}
}

func TestRawObjectLockHeaders(t *testing.T) {
	e := start(t, clock.System{})
	status, h, _ := raw(t, e, http.MethodPut, "/rawlock", "", map[string]string{"x-amz-bucket-object-lock-enabled": "true"})
	if status != http.StatusOK {
		t.Fatalf("CreateBucket: %d", status)
	}
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	status, h, body := raw(t, e, http.MethodPut, "/rawlock/k", "x", map[string]string{"x-amz-object-lock-mode": "GOVERNANCE"})
	if status != http.StatusBadRequest || !strings.Contains(body, "retain-until-date and x-amz-object-lock-mode must both be supplied") {
		t.Errorf("mode without a date: %d %s", status, body)
	}
	status, h, _ = raw(t, e, http.MethodPut, "/rawlock/k", "x", map[string]string{
		"x-amz-object-lock-mode": "GOVERNANCE", "x-amz-object-lock-retain-until-date": until})
	version := h.Get("x-amz-version-id")
	if status != http.StatusOK || version == "" {
		t.Fatalf("PutObject: %d %v", status, h)
	}
	status, _, body = raw(t, e, http.MethodDelete, "/rawlock/k?versionId="+version, "", nil)
	if status != http.StatusForbidden || !strings.Contains(body, "Access Denied because object protected by object lock.") {
		t.Errorf("delete: %d %s", status, body)
	}
	status, _, _ = raw(t, e, http.MethodDelete, "/rawlock/k?versionId="+version, "", map[string]string{"x-amz-bypass-governance-retention": "true"})
	if status != http.StatusNoContent {
		t.Errorf("delete with bypass: %d", status)
	}
}
