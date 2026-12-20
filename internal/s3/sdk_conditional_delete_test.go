package s3_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

// Conditional deletes: If-Match on DeleteObject, ETag on a DeleteObjects
// entry, evaluated against the current version of the key.
func TestSDKConditionalDeleteObject(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "bkt", s3.BucketOptions{})
	put := e.mustPut(t, "bkt", "k", "body")

	_, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), IfMatch: aws.String(`"0123456789abcdef0123456789abcdef"`),
	})
	wantAPIError(t, err, "PreconditionFailed")
	wantStatus(t, err, 412)
	if _, body := e.mustGet(t, &s3sdk.GetObjectInput{Bucket: aws.String("bkt"), Key: aws.String("k")}); body != "body" {
		t.Fatalf("object after a failed conditional delete = %q", body)
	}
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), IfMatch: put.ETag,
	}); err != nil {
		t.Fatalf("DeleteObject with the matching ETag: %v", err)
	}
	// The key is gone: a conditional delete of a missing key is NoSuchKey.
	_, err = e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), IfMatch: aws.String("*"),
	})
	wantAPIError(t, err, "NoSuchKey")
	wantStatus(t, err, 404)

	e.mustPut(t, "bkt", "star", "x")
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("star"), IfMatch: aws.String("*"),
	}); err != nil {
		t.Fatalf("DeleteObject If-Match: * of an existing key: %v", err)
	}
}

func TestSDKConditionalDeleteDeleteMarker(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "ver", s3.BucketOptions{})
	if _, err := e.client.PutBucketVersioning(ctx, &s3sdk.PutBucketVersioningInput{
		Bucket: aws.String("ver"), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	}); err != nil {
		t.Fatalf("PutBucketVersioning: %v", err)
	}
	put := e.mustPut(t, "ver", "k", "one")
	if _, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: aws.String("ver"), Key: aws.String("k")}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	// The current version is a delete marker: the object does not exist,
	// so even If-Match: * fails with 412, and so does the old ETag.
	for _, ifMatch := range []string{"*", aws.ToString(put.ETag)} {
		_, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{
			Bucket: aws.String("ver"), Key: aws.String("k"), IfMatch: aws.String(ifMatch),
		})
		wantAPIError(t, err, "PreconditionFailed")
	}
	versions, err := e.client.ListObjectVersions(ctx, &s3sdk.ListObjectVersionsInput{Bucket: aws.String("ver")})
	if err != nil || len(versions.Versions) != 1 || len(versions.DeleteMarkers) != 1 {
		t.Fatalf("ListObjectVersions = %+v, %v", versions, err)
	}
}

func TestSDKConditionalDeleteObjects(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "bkt", s3.BucketOptions{})
	a := e.mustPut(t, "bkt", "a", "a")
	e.mustPut(t, "bkt", "b", "b")
	e.mustPut(t, "bkt", "c", "c")
	out, err := e.client.DeleteObjects(ctx, &s3sdk.DeleteObjectsInput{
		Bucket: aws.String("bkt"),
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{
			{Key: aws.String("a"), ETag: a.ETag},
			{Key: aws.String("b"), ETag: aws.String(`"0123456789abcdef0123456789abcdef"`)},
			{Key: aws.String("c"), ETag: aws.String("*")},
			{Key: aws.String("missing"), ETag: aws.String("*")},
		}},
	})
	if err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}
	deleted := map[string]bool{}
	for _, d := range out.Deleted {
		deleted[aws.ToString(d.Key)] = true
	}
	errs := map[string]string{}
	for _, x := range out.Errors {
		errs[aws.ToString(x.Key)] = aws.ToString(x.Code)
	}
	if len(deleted) != 2 || !deleted["a"] || !deleted["c"] ||
		errs["b"] != "PreconditionFailed" || errs["missing"] != "NoSuchKey" || len(errs) != 2 {
		t.Fatalf("deleted %v, errors %v", deleted, errs)
	}
	if _, body := e.mustGet(t, &s3sdk.GetObjectInput{Bucket: aws.String("bkt"), Key: aws.String("b")}); body != "b" {
		t.Fatalf("b after a failed conditional delete = %q", body)
	}
}
