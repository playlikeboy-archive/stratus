package s3_test

import (
	"bytes"
	"crypto/md5"
	"crypto/sha512"
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/s3"
)

// sanityBuffer is the input of the xxHash project's sanity test vectors
// (fillTestBuffer in tests/sanity_test.c).
func sanityBuffer(n int) []byte {
	const prime32, prime64 = 2654435761, 11400714785074694797
	buf := make([]byte, n)
	gen := uint64(prime32)
	for i := range buf {
		buf[i] = byte(gen >> 56)
		gen *= prime64
	}
	return buf
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// The checksum algorithms S3 added in 2025: SHA512 and MD5 (the SDK computes
// SHA512 itself), and XXHASH64, XXHASH3 and XXHASH128 sent precomputed. The
// xxHash values are the official sanity vectors for the first 300 bytes of
// the sanity buffer with seed 0, big-endian.
func TestSDKNewerChecksumAlgorithms(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "bkt", s3.BucketOptions{})
	data := sanityBuffer(300)
	sha := sha512.Sum512(data)
	md := md5.Sum(data)

	put, err := e.client.PutObject(ctx, &s3sdk.PutObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("sha512"), Body: bytes.NewReader(data),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha512,
	})
	if err != nil || aws.ToString(put.ChecksumSHA512) != b64(sha[:]) || put.ChecksumType != types.ChecksumTypeFullObject {
		t.Fatalf("PutObject SHA512 = %+v, %v", put, err)
	}

	cases := []struct {
		key   string
		in    func(*s3sdk.PutObjectInput, string)
		value string
		out   func(*s3sdk.HeadObjectOutput) *string
	}{
		{"md5", func(in *s3sdk.PutObjectInput, v string) { in.ChecksumMD5 = aws.String(v) }, b64(md[:]),
			func(o *s3sdk.HeadObjectOutput) *string { return o.ChecksumMD5 }},
		{"xxhash64", func(in *s3sdk.PutObjectInput, v string) { in.ChecksumXXHASH64 = aws.String(v) }, "J9Dgc+wSgk8=",
			func(o *s3sdk.HeadObjectOutput) *string { return o.ChecksumXXHASH64 }},
		{"xxhash3", func(in *s3sdk.PutObjectInput, v string) { in.ChecksumXXHASH3 = aws.String(v) }, "fzcSIEZsSho=",
			func(o *s3sdk.HeadObjectOutput) *string { return o.ChecksumXXHASH3 }},
		{"xxhash128", func(in *s3sdk.PutObjectInput, v string) { in.ChecksumXXHASH128 = aws.String(v) }, "hZhQetC4/eF/NxIgRmxKGg==",
			func(o *s3sdk.HeadObjectOutput) *string { return o.ChecksumXXHASH128 }},
	}
	for _, c := range cases {
		// A wrong value is BadDigest: the checksum is verified.
		bad := &s3sdk.PutObjectInput{Bucket: aws.String("bkt"), Key: aws.String(c.key), Body: bytes.NewReader(data)}
		c.in(bad, b64(make([]byte, len(c.value)*3/4)))
		_, err := e.client.PutObject(ctx, bad)
		wantAPIError(t, err, "BadDigest")

		in := &s3sdk.PutObjectInput{Bucket: aws.String("bkt"), Key: aws.String(c.key), Body: bytes.NewReader(data)}
		c.in(in, c.value)
		if _, err := e.client.PutObject(ctx, in); err != nil {
			t.Fatalf("PutObject %s: %v", c.key, err)
		}
		head, err := e.client.HeadObject(ctx, &s3sdk.HeadObjectInput{
			Bucket: aws.String("bkt"), Key: aws.String(c.key), ChecksumMode: types.ChecksumModeEnabled,
		})
		if err != nil || aws.ToString(c.out(head)) != c.value || head.ChecksumType != types.ChecksumTypeFullObject {
			t.Fatalf("HeadObject %s = %v (%s), %v; want %s", c.key, aws.ToString(c.out(head)), head.ChecksumType, err, c.value)
		}
	}
	attrs, err := e.client.GetObjectAttributes(ctx, &s3sdk.GetObjectAttributesInput{
		Bucket: aws.String("bkt"), Key: aws.String("xxhash128"), ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum},
	})
	if err != nil || attrs.Checksum == nil || aws.ToString(attrs.Checksum.ChecksumXXHASH128) != "hZhQetC4/eF/NxIgRmxKGg==" {
		t.Fatalf("GetObjectAttributes = %+v, %v", attrs, err)
	}
	// CopyObject can recompute the checksum in one of them.
	cp, err := e.client.CopyObject(ctx, &s3sdk.CopyObjectInput{
		Bucket: aws.String("bkt"), Key: aws.String("copy"), CopySource: aws.String("bkt/sha512"),
		ChecksumAlgorithm: types.ChecksumAlgorithmXxhash64,
	})
	if err != nil || aws.ToString(cp.CopyObjectResult.ChecksumXXHASH64) != "J9Dgc+wSgk8=" {
		t.Fatalf("CopyObject with XXHASH64 = %+v, %v", cp, err)
	}
}

// In a multipart upload the newer algorithms are composite only, and must be
// named in CreateMultipartUpload for CompleteMultipartUpload to carry one.
func TestSDKNewerChecksumAlgorithmsMultipart(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "bkt", s3.BucketOptions{})

	for _, algo := range []types.ChecksumAlgorithm{types.ChecksumAlgorithmSha512, types.ChecksumAlgorithmXxhash3} {
		_, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{
			Bucket: aws.String("bkt"), Key: aws.String("k"), ChecksumAlgorithm: algo, ChecksumType: types.ChecksumTypeFullObject,
		})
		wantAPIError(t, err, "InvalidRequest")
	}

	// SHA512 composite: the SHA-512 of the parts' raw SHA-512s, "-<parts>".
	parts := [][]byte{bytes.Repeat([]byte("a"), 5*mib), []byte("tail")}
	created, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), ChecksumAlgorithm: types.ChecksumAlgorithmSha512,
	})
	if err != nil || created.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("CreateMultipartUpload = %+v, %v", created, err)
	}
	var completed []types.CompletedPart
	var ofParts []byte
	for i, p := range parts {
		n := aws.Int32(int32(i + 1))
		out, err := e.client.UploadPart(ctx, &s3sdk.UploadPartInput{
			Bucket: aws.String("bkt"), Key: aws.String("k"), UploadId: created.UploadId, PartNumber: n,
			Body: bytes.NewReader(p), ChecksumAlgorithm: types.ChecksumAlgorithmSha512,
		})
		sum := sha512.Sum512(p)
		if err != nil || aws.ToString(out.ChecksumSHA512) != b64(sum[:]) {
			t.Fatalf("UploadPart %d = %+v, %v", i+1, out, err)
		}
		ofParts = append(ofParts, sum[:]...)
		completed = append(completed, types.CompletedPart{PartNumber: n, ETag: out.ETag, ChecksumSHA512: out.ChecksumSHA512})
	}
	done, err := e.client.CompleteMultipartUpload(ctx, &s3sdk.CompleteMultipartUploadInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	composite := sha512.Sum512(ofParts)
	if err != nil || aws.ToString(done.ChecksumSHA512) != b64(composite[:])+"-2" || done.ChecksumType != types.ChecksumTypeComposite {
		t.Fatalf("CompleteMultipartUpload = %+v, %v", done, err)
	}

	// No algorithm at creation: a SHA512 checksum on completion is refused.
	plain, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{Bucket: aws.String("bkt"), Key: aws.String("p")})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	part, err := e.client.UploadPart(ctx, &s3sdk.UploadPartInput{
		Bucket: aws.String("bkt"), Key: aws.String("p"), UploadId: plain.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("x")),
	})
	if err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	whole := sha512.Sum512([]byte("x"))
	_, err = e.client.CompleteMultipartUpload(ctx, &s3sdk.CompleteMultipartUploadInput{
		Bucket: aws.String("bkt"), Key: aws.String("p"), UploadId: plain.UploadId, ChecksumSHA512: aws.String(b64(whole[:])),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}},
	})
	wantAPIError(t, err, "InvalidRequest")
}

// The x-amz-checksum-* header of CompleteMultipartUpload is the checksum of
// the whole object, verified against it, not against the XML body.
func TestSDKCompleteMultipartWholeObjectChecksum(t *testing.T) {
	e := start(t, clock.System{})
	ctx := t.Context()
	e.mustCreateBucket(t, "bkt", s3.BucketOptions{})
	created, err := e.client.CreateMultipartUpload(ctx, &s3sdk.CreateMultipartUploadInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32, ChecksumType: types.ChecksumTypeFullObject,
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	part, err := e.client.UploadPart(ctx, &s3sdk.UploadPartInput{
		Bucket: aws.String("bkt"), Key: aws.String("k"), UploadId: created.UploadId, PartNumber: aws.Int32(1),
		Body: bytes.NewReader([]byte("whole")), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32,
	})
	if err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	complete := func(sum string) (*s3sdk.CompleteMultipartUploadOutput, error) {
		return e.client.CompleteMultipartUpload(ctx, &s3sdk.CompleteMultipartUploadInput{
			Bucket: aws.String("bkt"), Key: aws.String("k"), UploadId: created.UploadId,
			ChecksumCRC32: aws.String(sum), ChecksumType: types.ChecksumTypeFullObject,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{
				{PartNumber: aws.Int32(1), ETag: part.ETag, ChecksumCRC32: part.ChecksumCRC32},
			}},
		})
	}
	_, err = complete(b64(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE([]byte("other")))))
	wantAPIError(t, err, "BadDigest")
	want := b64(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE([]byte("whole"))))
	done, err := complete(want)
	if err != nil || aws.ToString(done.ChecksumCRC32) != want {
		t.Fatalf("CompleteMultipartUpload = %+v, %v", done, err)
	}
}
