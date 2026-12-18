package s3_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

func TestSDKGetObjectAttributes(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "attrs", s3.BucketOptions{Versioning: true})
	bucket := aws.String("attrs")

	sum := sha256.Sum256([]byte("hello"))
	put, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("k"), Body: strings.NewReader("hello"),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
	if err != nil {
		t.Fatal(err)
	}
	all := []types.ObjectAttributes{types.ObjectAttributesEtag, types.ObjectAttributesChecksum, types.ObjectAttributesObjectParts,
		types.ObjectAttributesStorageClass, types.ObjectAttributesObjectSize}
	got, err := e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"), ObjectAttributes: all})
	if err != nil {
		t.Fatalf("GetObjectAttributes: %v", err)
	}
	if aws.ToString(got.ETag) != strings.Trim(aws.ToString(put.ETag), `"`) || aws.ToInt64(got.ObjectSize) != 5 ||
		got.StorageClass != types.StorageClassStandard || got.ObjectParts != nil ||
		got.Checksum == nil || aws.ToString(got.Checksum.ChecksumSHA256) != base64.StdEncoding.EncodeToString(sum[:]) ||
		aws.ToString(got.VersionId) != aws.ToString(put.VersionId) || got.LastModified == nil {
		t.Fatalf("GetObjectAttributes = %+v", got)
	}

	// Only what is asked for comes back.
	got, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"),
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if err != nil || got.ETag != nil || got.Checksum != nil || got.StorageClass != "" || aws.ToInt64(got.ObjectSize) != 5 {
		t.Fatalf("size only = %+v, %v", got, err)
	}

	// A multipart object lists its parts, in pages.
	created, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{Bucket: bucket, Key: aws.String("mp"),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc64nvme, ChecksumType: types.ChecksumTypeFullObject})
	if err != nil {
		t.Fatal(err)
	}
	parts := uploadParts(t, e, "attrs", "mp", aws.ToString(created.UploadId),
		bytes.Repeat([]byte{'a'}, 5*mib), bytes.Repeat([]byte{'b'}, 5*mib), []byte("tail"))
	if _, err := e.client.CompleteMultipartUpload(ctx, &s3sdk.CompleteMultipartUploadInput{Bucket: bucket, Key: aws.String("mp"),
		UploadId: created.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}}); err != nil {
		t.Fatal(err)
	}
	got, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("mp"), ObjectAttributes: all, MaxParts: aws.Int32(2)})
	if err != nil || got.ObjectParts == nil || aws.ToInt32(got.ObjectParts.TotalPartsCount) != 3 || len(got.ObjectParts.Parts) != 2 ||
		!aws.ToBool(got.ObjectParts.IsTruncated) || aws.ToInt32(got.ObjectParts.MaxParts) != 2 ||
		aws.ToInt32(got.ObjectParts.Parts[0].PartNumber) != 1 || aws.ToInt64(got.ObjectParts.Parts[0].Size) != 5*mib ||
		aws.ToString(got.ObjectParts.NextPartNumberMarker) != "2" || aws.ToInt64(got.ObjectSize) != 10*mib+4 {
		t.Fatalf("first page = %+v, %v", got, err)
	}
	if got.Checksum == nil || got.Checksum.ChecksumType != types.ChecksumTypeFullObject || got.Checksum.ChecksumCRC64NVME == nil {
		t.Errorf("multipart checksum = %+v", got.Checksum)
	}
	got, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("mp"), ObjectAttributes: all,
		MaxParts: aws.Int32(2), PartNumberMarker: aws.String("2")})
	if err != nil || len(got.ObjectParts.Parts) != 1 || aws.ToInt32(got.ObjectParts.Parts[0].PartNumber) != 3 ||
		aws.ToBool(got.ObjectParts.IsTruncated) || aws.ToInt64(got.ObjectParts.Parts[0].Size) != 4 {
		t.Fatalf("second page = %+v, %v", got, err)
	}

	// Versions and delete markers.
	v2, _ := e.client.PutObject(ctx, &s3sdk.PutObjectInput{Bucket: bucket, Key: aws.String("k"), Body: strings.NewReader("longer body")})
	got, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"), VersionId: put.VersionId,
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if err != nil || aws.ToInt64(got.ObjectSize) != 5 {
		t.Fatalf("old version = %+v, %v", got, err)
	}
	got, _ = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"),
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectSize}})
	if aws.ToInt64(got.ObjectSize) != 11 || aws.ToString(got.VersionId) != aws.ToString(v2.VersionId) {
		t.Fatalf("latest version = %+v", got)
	}
	del, err := e.client.DeleteObject(ctx, &s3sdk.DeleteObjectInput{Bucket: bucket, Key: aws.String("k")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"), ObjectAttributes: all})
	wantAPIError(t, err, "NoSuchKey")
	_, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("k"), VersionId: del.VersionId, ObjectAttributes: all})
	wantAPIError(t, err, "MethodNotAllowed")
	_, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("never"), ObjectAttributes: all})
	wantAPIError(t, err, "NoSuchKey")
	_, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("mp"), VersionId: aws.String("zzz"), ObjectAttributes: all})
	wantAPIError(t, err, "NoSuchVersion")
	_, err = e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{Bucket: bucket, Key: aws.String("mp"),
		ObjectAttributes: []types.ObjectAttributes{"Bogus"}})
	wantAPIError(t, err, "InvalidArgument")
	status, _, body := raw(t, e, http.MethodGet, "/attrs/mp?attributes", "", nil)
	if status != http.StatusBadRequest || !strings.Contains(body, "InvalidArgument") {
		t.Errorf("no attributes named: %d %s", status, body)
	}
}

func TestSDKRestoreObjectIsAccepted(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "cold", s3.BucketOptions{})
	e.mustPut(t, "cold", "k", "x")
	_, err := e.client.RestoreObject(ctx, &s3sdk.RestoreObjectInput{Bucket: aws.String("cold"), Key: aws.String("k"),
		RestoreRequest: &types.RestoreRequest{Days: aws.Int32(2), GlacierJobParameters: &types.GlacierJobParameters{Tier: types.TierStandard}}})
	if err != nil {
		t.Fatalf("RestoreObject: %v", err)
	}
	_, err = e.client.RestoreObject(ctx, &s3sdk.RestoreObjectInput{Bucket: aws.String("cold"), Key: aws.String("absent"),
		RestoreRequest: &types.RestoreRequest{Days: aws.Int32(2)}})
	wantAPIError(t, err, "NoSuchKey")
	// The object is untouched.
	_, body := e.mustGet(t, &s3sdk.GetObjectInput{Bucket: aws.String("cold"), Key: aws.String("k")})
	if body != "x" {
		t.Errorf("body after RestoreObject = %q", body)
	}
}
