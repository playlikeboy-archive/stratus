package s3_test

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

// Transitions, tag filters and NewerNoncurrentVersions are accepted, stored
// and returned as sent.
func TestSDKLifecycleFullConfiguration(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "life", s3.BucketOptions{})
	date := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	rules := []types.LifecycleRule{
		{
			ID: aws.String("archive"), Status: types.ExpirationStatusEnabled,
			Filter: &types.LifecycleRuleFilter{Prefix: aws.String("logs/")},
			Transitions: []types.Transition{
				{Days: aws.Int32(30), StorageClass: types.TransitionStorageClassStandardIa},
				{Days: aws.Int32(90), StorageClass: types.TransitionStorageClassGlacier},
			},
			NoncurrentVersionTransitions: []types.NoncurrentVersionTransition{
				{NoncurrentDays: aws.Int32(30), NewerNoncurrentVersions: aws.Int32(2), StorageClass: types.TransitionStorageClassGlacierIr},
			},
			NoncurrentVersionExpiration: &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(365), NewerNoncurrentVersions: aws.Int32(5)},
			Expiration:                  &types.LifecycleExpiration{Days: aws.Int32(400)},
		},
		{
			ID: aws.String("tagged"), Status: types.ExpirationStatusEnabled,
			Filter:      &types.LifecycleRuleFilter{Tag: &types.Tag{Key: aws.String("class"), Value: aws.String("temp")}},
			Transitions: []types.Transition{{Date: aws.Time(date), StorageClass: types.TransitionStorageClassDeepArchive}},
		},
		{
			ID: aws.String("and"), Status: types.ExpirationStatusDisabled,
			Filter: &types.LifecycleRuleFilter{And: &types.LifecycleRuleAndOperator{
				Prefix: aws.String("tmp/"), ObjectSizeGreaterThan: aws.Int64(10),
				Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("1")}, {Key: aws.String("b"), Value: aws.String("2")}},
			}},
			Expiration: &types.LifecycleExpiration{Days: aws.Int32(1)},
		},
	}
	put, err := e.client.PutBucketLifecycleConfiguration(ctx, &s3sdk.PutBucketLifecycleConfigurationInput{
		Bucket: aws.String("life"), LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: rules},
		TransitionDefaultMinimumObjectSize: types.TransitionDefaultMinimumObjectSizeVariesByStorageClass,
	})
	if err != nil || put.TransitionDefaultMinimumObjectSize != types.TransitionDefaultMinimumObjectSizeVariesByStorageClass {
		t.Fatalf("PutBucketLifecycleConfiguration = %+v, %v", put, err)
	}
	got, err := e.client.GetBucketLifecycleConfiguration(ctx, &s3sdk.GetBucketLifecycleConfigurationInput{Bucket: aws.String("life")})
	if err != nil || len(got.Rules) != 3 || got.TransitionDefaultMinimumObjectSize != types.TransitionDefaultMinimumObjectSizeVariesByStorageClass {
		t.Fatalf("GetBucketLifecycleConfiguration = %+v, %v", got, err)
	}
	a := got.Rules[0]
	if len(a.Transitions) != 2 || aws.ToInt32(a.Transitions[0].Days) != 30 || a.Transitions[0].StorageClass != types.TransitionStorageClassStandardIa ||
		a.Transitions[1].StorageClass != types.TransitionStorageClassGlacier || len(a.NoncurrentVersionTransitions) != 1 ||
		aws.ToInt32(a.NoncurrentVersionTransitions[0].NewerNoncurrentVersions) != 2 ||
		a.NoncurrentVersionTransitions[0].StorageClass != types.TransitionStorageClassGlacierIr ||
		aws.ToInt32(a.NoncurrentVersionExpiration.NewerNoncurrentVersions) != 5 || aws.ToInt32(a.NoncurrentVersionExpiration.NoncurrentDays) != 365 {
		t.Fatalf("rule archive = %+v", a)
	}
	b := got.Rules[1]
	if b.Filter == nil || b.Filter.Tag == nil || aws.ToString(b.Filter.Tag.Key) != "class" || len(b.Transitions) != 1 ||
		!aws.ToTime(b.Transitions[0].Date).Equal(date) || b.Transitions[0].StorageClass != types.TransitionStorageClassDeepArchive {
		t.Fatalf("rule tagged = %+v", b)
	}
	c := got.Rules[2]
	if c.Status != types.ExpirationStatusDisabled || c.Filter == nil || c.Filter.And == nil || len(c.Filter.And.Tags) != 2 ||
		aws.ToString(c.Filter.And.Prefix) != "tmp/" || aws.ToInt64(c.Filter.And.ObjectSizeGreaterThan) != 10 {
		t.Fatalf("rule and = %+v", c)
	}
}

func TestSDKLifecycleValidation(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "life", s3.BucketOptions{})
	put := func(rule types.LifecycleRule) error {
		rule.Status = types.ExpirationStatusEnabled
		_, err := e.client.PutBucketLifecycleConfiguration(ctx, &s3sdk.PutBucketLifecycleConfigurationInput{
			Bucket: aws.String("life"), LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{rule}},
		})
		return err
	}
	prefix := &types.LifecycleRuleFilter{Prefix: aws.String("")}
	for name, c := range map[string]struct {
		rule types.LifecycleRule
		code string
	}{
		"storage class": {types.LifecycleRule{Filter: prefix,
			Transitions: []types.Transition{{Days: aws.Int32(1), StorageClass: "STANDARD"}}}, "InvalidStorageClass"},
		"mixed days and date": {types.LifecycleRule{Filter: prefix,
			Transitions: []types.Transition{{Date: aws.Time(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)), StorageClass: types.TransitionStorageClassGlacier}},
			Expiration:  &types.LifecycleExpiration{Days: aws.Int32(10)}}, "InvalidRequest"},
		"date not at midnight": {types.LifecycleRule{Filter: prefix,
			Transitions: []types.Transition{{Date: aws.Time(time.Date(2030, 1, 1, 5, 0, 0, 0, time.UTC)), StorageClass: types.TransitionStorageClassGlacier}}}, "InvalidArgument"},
		"newer noncurrent over 100": {types.LifecycleRule{Filter: prefix,
			NoncurrentVersionExpiration: &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(1), NewerNoncurrentVersions: aws.Int32(101)}}, "InvalidArgument"},
		"newer noncurrent without a filter": {types.LifecycleRule{Prefix: aws.String(""),
			NoncurrentVersionExpiration: &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(1), NewerNoncurrentVersions: aws.Int32(1)}}, "InvalidRequest"},
	} {
		if err := put(c.rule); err == nil || !strings.Contains(err.Error(), c.code) {
			t.Errorf("%s: %v, want %s", name, err, c.code)
		}
	}
}

// Tag filters and NewerNoncurrentVersions are applied by ExpireLifecycle;
// transitions are not (every object stays in STANDARD).
func TestSDKLifecycleTagFilterAndNewerNoncurrentVersions(t *testing.T) {
	fake := clock.NewFake(epoch)
	e := start(t, fake)
	ctx := t.Context()
	e.mustCreateBucket(t, "life", s3.BucketOptions{})
	if _, err := e.client.PutBucketVersioning(ctx, &s3sdk.PutBucketVersioningInput{
		Bucket: aws.String("life"), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.PutBucketLifecycleConfiguration(ctx, &s3sdk.PutBucketLifecycleConfigurationInput{
		Bucket: aws.String("life"), LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{
			{
				ID: aws.String("temp"), Status: types.ExpirationStatusEnabled,
				Filter:      &types.LifecycleRuleFilter{Tag: &types.Tag{Key: aws.String("class"), Value: aws.String("temp")}},
				Expiration:  &types.LifecycleExpiration{Days: aws.Int32(1)},
				Transitions: []types.Transition{{Days: aws.Int32(0), StorageClass: types.TransitionStorageClassGlacier}},
			},
			{
				ID: aws.String("history"), Status: types.ExpirationStatusEnabled,
				Filter:                      &types.LifecycleRuleFilter{Prefix: aws.String("hist/")},
				NoncurrentVersionExpiration: &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(1), NewerNoncurrentVersions: aws.Int32(2)},
			},
		}},
	}); err != nil {
		t.Fatalf("PutBucketLifecycleConfiguration: %v", err)
	}
	if _, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{
		Bucket: aws.String("life"), Key: aws.String("tagged"), Body: strings.NewReader("x"), Tagging: aws.String("class=temp"),
	}); err != nil {
		t.Fatal(err)
	}
	e.mustPut(t, "life", "untagged", "x")
	for _, body := range []string{"v1", "v2", "v3", "v4", "v5"} {
		e.mustPut(t, "life", "hist/k", body)
	}
	fake.Advance(3 * 24 * time.Hour)
	// One current version expired (a delete marker over "tagged") and two of
	// the four noncurrent versions of hist/k; the two newest stay.
	if n := e.svc.ExpireLifecycle(); n != 3 {
		t.Fatalf("ExpireLifecycle = %d, want 3", n)
	}
	head, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: aws.String("life"), Key: aws.String("untagged")})
	if err != nil || head.StorageClass != "" && head.StorageClass != types.StorageClassStandard {
		t.Fatalf("untagged = %+v, %v", head, err)
	}
	if _, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{Bucket: aws.String("life"), Key: aws.String("tagged")}); err == nil {
		t.Fatal("the tagged object did not expire")
	}
	versions, err := e.client.ListObjectVersions(ctx, &s3sdk.ListObjectVersionsInput{Bucket: aws.String("life"), Prefix: aws.String("hist/")})
	if err != nil || len(versions.Versions) != 3 {
		t.Fatalf("hist/k versions = %d, %v; want the current one and two noncurrent", len(versions.Versions), err)
	}
}
