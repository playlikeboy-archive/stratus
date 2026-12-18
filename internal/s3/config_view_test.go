package s3_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

func TestBucketConfigView(t *testing.T) {
	e := start(t, clock.System{})
	e.mustCreateBucket(t, "plain", s3.BucketOptions{})
	v, err := e.svc.BucketConfig("plain")
	if err != nil || v.CORS != nil || v.Policy != "" || v.ObjectLock != nil || len(v.Stored) != 0 || v.Configurations != nil {
		t.Fatalf("a plain bucket's configuration = %+v, %v", v, err)
	}
	if _, err := e.svc.BucketConfig("missing"); err == nil {
		t.Error("BucketConfig of a missing bucket succeeded")
	}

	ctx := t.Context()
	if _, err := e.client.CreateBucket(ctx, &s3sdk.CreateBucketInput{Bucket: aws.String("locked"), ObjectLockEnabledForBucket: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::locked/*"}]}`
	steps := []func() error{
		func() error {
			_, err := e.client.PutBucketCors(ctx, &s3sdk.PutBucketCorsInput{Bucket: aws.String("locked"), CORSConfiguration: &types.CORSConfiguration{
				CORSRules: []types.CORSRule{{AllowedMethods: []string{"GET"}, AllowedOrigins: []string{"*"}}}}})
			return err
		},
		func() error {
			_, err := e.client.PutBucketPolicy(ctx, &s3sdk.PutBucketPolicyInput{Bucket: aws.String("locked"), Policy: aws.String(policy)})
			return err
		},
		func() error {
			_, err := e.client.PutObjectLockConfiguration(ctx, &s3sdk.PutObjectLockConfigurationInput{Bucket: aws.String("locked"),
				ObjectLockConfiguration: &types.ObjectLockConfiguration{ObjectLockEnabled: types.ObjectLockEnabledEnabled,
					Rule: &types.ObjectLockRule{DefaultRetention: &types.DefaultRetention{Mode: types.ObjectLockRetentionModeGovernance, Days: aws.Int32(7)}}}})
			return err
		},
		func() error {
			_, err := e.client.PutBucketWebsite(ctx, &s3sdk.PutBucketWebsiteInput{Bucket: aws.String("locked"),
				WebsiteConfiguration: &types.WebsiteConfiguration{IndexDocument: &types.IndexDocument{Suffix: aws.String("index.html")}}})
			return err
		},
		func() error {
			_, err := e.client.PutBucketMetricsConfiguration(ctx, &s3sdk.PutBucketMetricsConfigurationInput{Bucket: aws.String("locked"),
				Id: aws.String("all"), MetricsConfiguration: &types.MetricsConfiguration{Id: aws.String("all")}})
			return err
		},
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	v, err = e.svc.BucketConfig("locked")
	if err != nil {
		t.Fatal(err)
	}
	if len(v.CORS) != 1 || v.CORS[0].AllowedMethods[0] != "GET" {
		t.Errorf("CORS = %+v", v.CORS)
	}
	if v.Policy != policy {
		t.Errorf("Policy = %q", v.Policy)
	}
	if v.ObjectLock == nil || v.ObjectLock.Mode != "GOVERNANCE" || v.ObjectLock.Days != 7 {
		t.Errorf("ObjectLock = %+v", v.ObjectLock)
	}
	if !strings.Contains(v.Stored["website"], "index.html") {
		t.Errorf("Stored = %v", v.Stored)
	}
	if ids := v.Configurations["metrics"]; len(ids) != 1 || ids[0] != "all" {
		t.Errorf("Configurations = %v", v.Configurations)
	}
}
