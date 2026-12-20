package ssm_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"

	"github.com/stratus-emulator/stratus/internal/awsapi"
	"github.com/stratus-emulator/stratus/internal/clock"
	"github.com/stratus-emulator/stratus/internal/gateway"
	"github.com/stratus-emulator/stratus/internal/ssm"
)

var start = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

type env struct {
	client *sdk.Client
	svc    *ssm.Service
	clock  *clock.Fake
}

func newEnv(t *testing.T) *env {
	t.Helper()
	clk := clock.NewFake(start)
	svc := ssm.New(awsapi.Identity{Account: awsapi.DefaultAccount, Region: awsapi.DefaultRegion}, clk)
	srv := httptest.NewServer(gateway.New(svc))
	t.Cleanup(srv.Close)
	client := sdk.New(sdk.Options{
		Region:       awsapi.DefaultRegion,
		BaseEndpoint: aws.String(srv.URL),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	return &env{client: client, svc: svc, clock: clk}
}

func (e *env) put(t *testing.T, name, value string, typ types.ParameterType) *sdk.PutParameterOutput {
	t.Helper()
	out, err := e.client.PutParameter(t.Context(), &sdk.PutParameterInput{Name: aws.String(name), Value: aws.String(value), Type: typ})
	if err != nil {
		t.Fatalf("PutParameter(%s): %v", name, err)
	}
	return out
}

func (e *env) overwrite(t *testing.T, name, value string) *sdk.PutParameterOutput {
	t.Helper()
	out, err := e.client.PutParameter(t.Context(), &sdk.PutParameterInput{Name: aws.String(name), Value: aws.String(value), Overwrite: aws.Bool(true)})
	if err != nil {
		t.Fatalf("PutParameter(%s, overwrite): %v", name, err)
	}
	return out
}

func (e *env) get(t *testing.T, name string) *types.Parameter {
	t.Helper()
	out, err := e.client.GetParameter(t.Context(), &sdk.GetParameterInput{Name: aws.String(name), WithDecryption: aws.Bool(true)})
	if err != nil {
		t.Fatalf("GetParameter(%s): %v", name, err)
	}
	return out.Parameter
}

// code is the error code of an API error, for the errors the SDK has no type for.
func code(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func TestSDKPutAndGet(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	out := e.put(t, "/app/feature-flag", "on", types.ParameterTypeString)
	if out.Version != 1 || out.Tier != types.ParameterTierStandard {
		t.Fatalf("PutParameter = %+v", out)
	}
	p := e.get(t, "/app/feature-flag")
	if *p.Value != "on" || p.Type != types.ParameterTypeString || p.Version != 1 || p.DataType == nil || *p.DataType != "text" ||
		*p.ARN != "arn:aws:ssm:eu-central-1:000000000000:parameter/app/feature-flag" || !p.LastModifiedDate.Equal(start) {
		t.Fatalf("GetParameter = %+v", p)
	}
	flat := e.put(t, "flat", "x", "")
	if flat.Version != 1 {
		t.Fatalf("a put without a type = %+v", flat)
	}
	if p := e.get(t, "flat"); p.Type != types.ParameterTypeString || *p.ARN != "arn:aws:ssm:eu-central-1:000000000000:parameter/flat" {
		t.Fatalf("flat = %+v", p)
	}
	byARN, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("arn:aws:ssm:eu-central-1:000000000000:parameter/app/feature-flag")})
	if err != nil || *byARN.Parameter.Name != "/app/feature-flag" {
		t.Fatalf("by ARN = %+v, %v", byARN, err)
	}
	if _, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("arn:aws:ssm:eu-central-1:000000000000:parameter/flat")}); err != nil {
		t.Fatalf("a flat name by ARN: %v", err)
	}

	var notFound *types.ParameterNotFound
	if _, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/missing")}); !errors.As(err, &notFound) {
		t.Fatalf("GetParameter(missing) = %v, want ParameterNotFound", err)
	}
	var exists *types.ParameterAlreadyExists
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("flat"), Value: aws.String("y")}); !errors.As(err, &exists) {
		t.Fatalf("a second put = %v, want ParameterAlreadyExists", err)
	}
}

func TestSDKPutValidation(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	put := func(in sdk.PutParameterInput) error {
		_, err := e.client.PutParameter(ctx, &in)
		return err
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("bad name"), Value: aws.String("x")}); code(err) != "ValidationException" {
		t.Fatalf("bad characters = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("/ssmfoo"), Value: aws.String("x")}); code(err) != "ValidationException" {
		t.Fatalf("reserved prefix = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("/a/"), Value: aws.String("x")}); code(err) != "ValidationException" {
		t.Fatalf("trailing slash = %v", err)
	}
	var deep *types.HierarchyLevelLimitExceededException
	if err := put(sdk.PutParameterInput{Name: aws.String("/" + strings.Repeat("a/", 15) + "a"), Value: aws.String("x")}); !errors.As(err, &deep) {
		t.Fatalf("16 levels = %v, want HierarchyLevelLimitExceededException", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("v"), Value: aws.String("")}); code(err) != "ValidationException" {
		t.Fatalf("empty value = %v", err)
	}
	var unsupported *types.UnsupportedParameterType
	if err := put(sdk.PutParameterInput{Name: aws.String("v"), Value: aws.String("x"), Type: "Bogus"}); !errors.As(err, &unsupported) {
		t.Fatalf("bad type = %v, want UnsupportedParameterType", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("v"), Value: aws.String("x"), DataType: aws.String("TEXT")}); code(err) != "ValidationException" {
		t.Fatalf("bad data type = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("v"), Value: aws.String("x"), Tier: "Gold"}); code(err) != "ValidationException" {
		t.Fatalf("bad tier = %v", err)
	}
	big := strings.Repeat("x", 4097)
	if err := put(sdk.PutParameterInput{Name: aws.String("big"), Value: aws.String(big)}); code(err) != "ValidationException" {
		t.Fatalf("4097 characters in the standard tier = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("big"), Value: aws.String(big), Tier: types.ParameterTierAdvanced}); err != nil {
		t.Fatalf("4097 characters in the advanced tier: %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("big"), Value: aws.String("small"), Tier: types.ParameterTierStandard, Overwrite: aws.Bool(true)}); code(err) != "ValidationException" {
		t.Fatalf("a downgrade = %v", err)
	}
	// Intelligent-Tiering takes the tier the value needs.
	out, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("smart"), Value: aws.String("x"), Tier: types.ParameterTierIntelligentTiering})
	if err != nil || out.Tier != types.ParameterTierStandard {
		t.Fatalf("Intelligent-Tiering = %+v, %v", out, err)
	}
	out, err = e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("smart2"), Value: aws.String(big), Tier: types.ParameterTierIntelligentTiering})
	if err != nil || out.Tier != types.ParameterTierAdvanced {
		t.Fatalf("Intelligent-Tiering(big) = %+v, %v", out, err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("pol"), Value: aws.String("x"), Policies: aws.String(`[{"Type":"Expiration","Version":"1.0","Attributes":{"Timestamp":"2030-01-01T00:00:00.000Z"}}]`)}); code(err) != "ValidationException" {
		t.Fatalf("a policy on the standard tier = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("pol"), Value: aws.String("x"), Tier: types.ParameterTierAdvanced, Policies: aws.String(`[{"Type":"Expiration","Version":"1.0","Attributes":{"Timestamp":"2030-01-01T00:00:00.000Z"}}]`)}); err != nil {
		t.Fatalf("a policy on the advanced tier: %v", err)
	}
	var badPolicy *types.InvalidPolicyAttributeException
	if err := put(sdk.PutParameterInput{Name: aws.String("pol2"), Value: aws.String("x"), Tier: types.ParameterTierAdvanced, Policies: aws.String(`nope`)}); !errors.As(err, &badPolicy) {
		t.Fatalf("a bad policy = %v, want InvalidPolicyAttributeException", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("img"), Value: aws.String("not-an-ami"), DataType: aws.String("aws:ec2:image")}); code(err) != "ParameterPatternMismatchException" {
		t.Fatalf("a bad AMI = %v", err)
	}
	if err := put(sdk.PutParameterInput{Name: aws.String("img"), Value: aws.String("ami-0123456789abcdef0"), DataType: aws.String("aws:ec2:image")}); err != nil {
		t.Fatalf("a good AMI: %v", err)
	}
	if p := e.get(t, "img"); *p.DataType != "aws:ec2:image" {
		t.Fatalf("data type = %v", *p.DataType)
	}
}

func TestSDKAllowedPattern(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	pattern := `\d{3}-\d{4}`
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("phone"), Value: aws.String("555-1234"), AllowedPattern: aws.String(pattern)}); err != nil {
		t.Fatal(err)
	}
	var mismatch *types.ParameterPatternMismatchException
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("phone"), Value: aws.String("abc"), Overwrite: aws.Bool(true)}); !errors.As(err, &mismatch) {
		t.Fatalf("a value outside the kept pattern = %v, want ParameterPatternMismatchException", err)
	}
	// Full match, not a search.
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("phone"), Value: aws.String("x555-1234"), Overwrite: aws.Bool(true)}); !errors.As(err, &mismatch) {
		t.Fatalf("a value that contains a match = %v, want ParameterPatternMismatchException", err)
	}
	var invalid *types.InvalidAllowedPatternException
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("p2"), Value: aws.String("x"), AllowedPattern: aws.String("(")}); !errors.As(err, &invalid) {
		t.Fatalf("a bad pattern = %v, want InvalidAllowedPatternException", err)
	}
	d, _ := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{})
	if len(d.Parameters) != 1 || *d.Parameters[0].AllowedPattern != pattern {
		t.Fatalf("DescribeParameters = %+v", d.Parameters)
	}
}

func TestSDKVersionsSelectorsAndLabels(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.put(t, "/v", "one", types.ParameterTypeString)
	e.clock.Advance(time.Minute)
	if out := e.overwrite(t, "/v", "two"); out.Version != 2 {
		t.Fatalf("overwrite = %+v", out)
	}
	e.overwrite(t, "/v", "three")

	for sel, want := range map[string]string{"/v": "three", "/v:1": "one", "/v:2": "two", "/v:3": "three"} {
		got, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String(sel)})
		if err != nil || *got.Parameter.Value != want {
			t.Fatalf("GetParameter(%s) = %+v, %v; want %s", sel, got, err, want)
		}
	}
	got, _ := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/v:2")})
	if got.Parameter.Selector == nil || *got.Parameter.Selector != ":2" || *got.Parameter.Name != "/v" {
		t.Fatalf("selector = %+v", got.Parameter)
	}
	var vnf *types.ParameterVersionNotFound
	if _, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/v:9")}); !errors.As(err, &vnf) {
		t.Fatalf("version 9 = %v, want ParameterVersionNotFound", err)
	}
	if _, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/v:nolabel")}); !errors.As(err, &vnf) {
		t.Fatalf("unknown label = %v, want ParameterVersionNotFound", err)
	}

	lab, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{
		Name: aws.String("/v"), ParameterVersion: aws.Int64(1), Labels: []string{"prod", "stable", "1bad", "aws-x", "ssmy", "has space"},
	})
	if err != nil || lab.ParameterVersion != 1 || fmt.Sprint(lab.InvalidLabels) != "[1bad aws-x ssmy has space]" {
		t.Fatalf("LabelParameterVersion = %+v, %v", lab, err)
	}
	if got := e.get(t, "/v:prod"); *got.Value != "one" || *got.Selector != ":prod" {
		t.Fatalf("by label = %+v", got)
	}
	// A label moves to another version; with no version given, the latest.
	lab, err = e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/v"), Labels: []string{"prod"}})
	if err != nil || lab.ParameterVersion != 3 {
		t.Fatalf("relabel = %+v, %v", lab, err)
	}
	if got := e.get(t, "/v:prod"); *got.Value != "three" {
		t.Fatalf("moved label = %+v", got)
	}
	if _, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/v"), ParameterVersion: aws.Int64(7), Labels: []string{"x"}}); !errors.As(err, &vnf) {
		t.Fatalf("labelling version 7 = %v, want ParameterVersionNotFound", err)
	}
	var many []string
	for i := range 10 {
		many = append(many, fmt.Sprint("l", i))
	}
	if _, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/v"), ParameterVersion: aws.Int64(2), Labels: many}); err != nil {
		t.Fatal(err)
	}
	var limit *types.ParameterVersionLabelLimitExceeded
	if _, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/v"), ParameterVersion: aws.Int64(2), Labels: []string{"eleventh"}}); !errors.As(err, &limit) {
		t.Fatalf("an 11th label = %v, want ParameterVersionLabelLimitExceeded", err)
	}

	un, err := e.client.UnlabelParameterVersion(ctx, &sdk.UnlabelParameterVersionInput{Name: aws.String("/v"), ParameterVersion: aws.Int64(2), Labels: []string{"l0", "nope"}})
	if err != nil || fmt.Sprint(un.RemovedLabels) != "[l0]" || fmt.Sprint(un.InvalidLabels) != "[nope]" {
		t.Fatalf("UnlabelParameterVersion = %+v, %v", un, err)
	}

	hist, err := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/v")})
	if err != nil || len(hist.Parameters) != 3 {
		t.Fatalf("GetParameterHistory = %+v, %v", hist, err)
	}
	h := hist.Parameters
	if *h[0].Value != "one" || h[0].Version != 1 || *h[2].Value != "three" || fmt.Sprint(h[2].Labels) != "[prod]" ||
		!h[0].LastModifiedDate.Equal(start) || !h[1].LastModifiedDate.Equal(start.Add(time.Minute)) || len(h[1].Labels) != 9 {
		t.Fatalf("history = %+v", h)
	}
	page, err := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/v"), MaxResults: aws.Int32(2)})
	if err != nil || len(page.Parameters) != 2 || page.NextToken == nil {
		t.Fatalf("history page = %+v, %v", page, err)
	}
	rest, err := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/v"), NextToken: page.NextToken})
	if err != nil || len(rest.Parameters) != 1 || *rest.Parameters[0].Value != "three" {
		t.Fatalf("history rest = %+v, %v", rest, err)
	}
	var notFound *types.ParameterNotFound
	if _, err := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/none")}); !errors.As(err, &notFound) {
		t.Fatalf("history of a missing parameter = %v", err)
	}
}

func TestSDKVersionLimit(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.put(t, "/n", "1", types.ParameterTypeString)
	for i := 2; i <= 100; i++ {
		e.overwrite(t, "/n", fmt.Sprint(i))
	}
	// The 101st version drops the first.
	if out := e.overwrite(t, "/n", "101"); out.Version != 101 {
		t.Fatalf("version = %d", out.Version)
	}
	hist, err := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/n"), MaxResults: aws.Int32(50)})
	if err != nil || hist.Parameters[0].Version != 2 {
		t.Fatalf("history starts at %+v, %v", hist.Parameters[0], err)
	}
	var vnf *types.ParameterVersionNotFound
	if _, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/n:1")}); !errors.As(err, &vnf) {
		t.Fatalf("the dropped version = %v", err)
	}
	// A label on the oldest version holds it, and the put fails.
	if _, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/n"), ParameterVersion: aws.Int64(2), Labels: []string{"keep"}}); err != nil {
		t.Fatal(err)
	}
	var max *types.ParameterMaxVersionLimitExceeded
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("/n"), Value: aws.String("102"), Overwrite: aws.Bool(true)}); !errors.As(err, &max) {
		t.Fatalf("put over a labelled oldest version = %v, want ParameterMaxVersionLimitExceeded", err)
	}
}

func TestSDKSecureString(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("/db/pass"), Value: aws.String("s3cret"), Type: types.ParameterTypeSecureString}); err != nil {
		t.Fatal(err)
	}
	plain := e.get(t, "/db/pass")
	if *plain.Value != "s3cret" || plain.Type != types.ParameterTypeSecureString {
		t.Fatalf("decrypted = %+v", plain)
	}
	raw, err := e.client.GetParameter(ctx, &sdk.GetParameterInput{Name: aws.String("/db/pass")})
	if err != nil || *raw.Parameter.Value == "s3cret" || !strings.Contains(*raw.Parameter.Value, "s3cret") {
		t.Fatalf("without decryption = %+v, %v", raw, err)
	}
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("/db/key"), Value: aws.String("v"), Type: types.ParameterTypeSecureString, KeyId: aws.String("alias/mine")}); err != nil {
		t.Fatal(err)
	}
	d, _ := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("KeyId"), Values: []string{"alias/mine"}}}})
	if len(d.Parameters) != 1 || *d.Parameters[0].Name != "/db/key" {
		t.Fatalf("by KeyId = %+v", d.Parameters)
	}
	d, _ = e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("Type"), Values: []string{"SecureString"}}}})
	if len(d.Parameters) != 2 || *d.Parameters[1].KeyId != "alias/aws/ssm" {
		t.Fatalf("by Type = %+v", d.Parameters)
	}
	var mismatch *types.HierarchyTypeMismatchException
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("/db/pass"), Value: aws.String("v"), Type: types.ParameterTypeString, Overwrite: aws.Bool(true)}); !errors.As(err, &mismatch) {
		t.Fatalf("changing the type of a parameter = %v, want HierarchyTypeMismatchException", err)
	}
	hist, _ := e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/db/pass")})
	if *hist.Parameters[0].Value == "s3cret" {
		t.Fatal("history shows the value without decryption")
	}
	hist, _ = e.client.GetParameterHistory(ctx, &sdk.GetParameterHistoryInput{Name: aws.String("/db/pass"), WithDecryption: aws.Bool(true)})
	if *hist.Parameters[0].Value != "s3cret" {
		t.Fatal("history hides the value with decryption")
	}
}

func TestSDKStringListAndOverwriteKeepsMetadata(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{
		Name: aws.String("list"), Value: aws.String("a,b,c"), Type: types.ParameterTypeStringList, Description: aws.String("letters"),
	}); err != nil {
		t.Fatal(err)
	}
	e.overwrite(t, "list", "d,e")
	p := e.get(t, "list")
	if p.Type != types.ParameterTypeStringList || *p.Value != "d,e" || p.Version != 2 {
		t.Fatalf("parameter = %+v", p)
	}
	d, _ := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{})
	m := d.Parameters[0]
	if *m.Description != "letters" || m.Version != 2 || m.Tier != types.ParameterTierStandard || *m.LastModifiedUser == "" {
		t.Fatalf("metadata = %+v", m)
	}
	var invalid bool
	_, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{
		Name: aws.String("list"), Value: aws.String("x"), Overwrite: aws.Bool(true), Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("b")}},
	})
	invalid = code(err) == "ValidationException"
	if !invalid {
		t.Fatalf("tags with overwrite = %v", err)
	}
}

func TestSDKGetParameters(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.put(t, "/a", "1", types.ParameterTypeString)
	e.put(t, "/b", "2", types.ParameterTypeString)
	e.overwrite(t, "/b", "22")
	out, err := e.client.GetParameters(ctx, &sdk.GetParametersInput{Names: []string{"/a", "/b:1", "/missing", "/b:7", "/a"}})
	if err != nil || len(out.Parameters) != 2 || fmt.Sprint(out.InvalidParameters) != "[/missing /b:7]" {
		t.Fatalf("GetParameters = %+v, %v", out, err)
	}
	if *out.Parameters[1].Value != "2" {
		t.Fatalf("/b:1 = %+v", out.Parameters[1])
	}
	var names []string
	for i := range 11 {
		names = append(names, fmt.Sprint("/n", i))
	}
	if _, err := e.client.GetParameters(ctx, &sdk.GetParametersInput{Names: names}); code(err) != "ValidationException" {
		t.Fatalf("11 names = %v", err)
	}
}

func TestSDKGetParametersByPath(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, n := range []string{"/app/a", "/app/b", "/app/sub/c", "/app/sub/deep/d", "/other/e", "/appx", "top"} {
		e.put(t, n, "v-"+n, types.ParameterTypeString)
	}
	e.put(t, "/app/sec", "hidden", types.ParameterTypeSecureString)
	names := func(in *sdk.GetParametersByPathInput) []string {
		t.Helper()
		var out []string
		for {
			page, err := e.client.GetParametersByPath(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range page.Parameters {
				out = append(out, *p.Name)
			}
			if page.NextToken == nil {
				return out
			}
			in.NextToken = page.NextToken
		}
	}
	eq := func(got []string, want string) {
		t.Helper()
		if fmt.Sprint(got) != want {
			t.Fatalf("got %v, want %s", got, want)
		}
	}
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/app")}), "[/app/a /app/b /app/sec]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/app"), Recursive: aws.Bool(true)}), "[/app/a /app/b /app/sec /app/sub/c /app/sub/deep/d]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/app"), Recursive: aws.Bool(true), MaxResults: aws.Int32(2)}), "[/app/a /app/b /app/sec /app/sub/c /app/sub/deep/d]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/")}), "[/appx]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/"), Recursive: aws.Bool(true), MaxResults: aws.Int32(3)}), "[/app/a /app/b /app/sec /app/sub/c /app/sub/deep/d /appx /other/e]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/app"), ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("Type"), Values: []string{"SecureString"}}}}), "[/app/sec]")
	eq(names(&sdk.GetParametersByPathInput{Path: aws.String("/nothing")}), "[]")

	dec, _ := e.client.GetParametersByPath(ctx, &sdk.GetParametersByPathInput{Path: aws.String("/app"), WithDecryption: aws.Bool(true), ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("Type"), Values: []string{"SecureString"}}}})
	if *dec.Parameters[0].Value != "hidden" {
		t.Fatalf("decrypted = %+v", dec.Parameters[0])
	}
	for _, in := range []sdk.GetParametersByPathInput{
		{Path: aws.String("app")},
		{Path: aws.String("/app/")},
		{Path: aws.String("/app"), MaxResults: aws.Int32(11)},
	} {
		if _, err := e.client.GetParametersByPath(ctx, &in); code(err) != "ValidationException" {
			t.Fatalf("GetParametersByPath(%s, %v) = %v", *in.Path, in.MaxResults, err)
		}
	}
	if _, err := e.client.GetParametersByPath(ctx, &sdk.GetParametersByPathInput{Path: aws.String("/app"), ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("Bogus"), Values: []string{"x"}}}}); code(err) != "InvalidFilterKey" {
		t.Fatalf("a bad filter key = %v", err)
	}
	var badToken *types.InvalidNextToken
	if _, err := e.client.GetParametersByPath(ctx, &sdk.GetParametersByPathInput{Path: aws.String("/app"), NextToken: aws.String("!!")}); !errors.As(err, &badToken) {
		t.Fatalf("a bad token = %v, want InvalidNextToken", err)
	}

	// With a Label filter the version carrying the label answers.
	e.overwrite(t, "/app/a", "second")
	if _, err := e.client.LabelParameterVersion(ctx, &sdk.LabelParameterVersionInput{Name: aws.String("/app/a"), ParameterVersion: aws.Int64(1), Labels: []string{"old"}}); err != nil {
		t.Fatal(err)
	}
	out, _ := e.client.GetParametersByPath(ctx, &sdk.GetParametersByPathInput{Path: aws.String("/app"), ParameterFilters: []types.ParameterStringFilter{{Key: aws.String("Label"), Values: []string{"old"}}}})
	if len(out.Parameters) != 1 || *out.Parameters[0].Value != "v-/app/a" {
		t.Fatalf("by label = %+v", out.Parameters)
	}
}

func TestSDKDescribeParameters(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for i, n := range []string{"/app/a", "/app/b", "/app/sub/c", "/other/d"} {
		_, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{
			Name: aws.String(n), Value: aws.String("v"), Type: types.ParameterTypeString,
			Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String([]string{"dev", "prod"}[i%2])}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	names := func(in *sdk.DescribeParametersInput) []string {
		t.Helper()
		var out []string
		for {
			page, err := e.client.DescribeParameters(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range page.Parameters {
				out = append(out, *p.Name)
			}
			if page.NextToken == nil {
				return out
			}
			in.NextToken = page.NextToken
		}
	}
	eq := func(got []string, want string) {
		t.Helper()
		if fmt.Sprint(got) != want {
			t.Fatalf("got %v, want %s", got, want)
		}
	}
	f := func(key, option string, values ...string) types.ParameterStringFilter {
		return types.ParameterStringFilter{Key: aws.String(key), Option: aws.String(option), Values: values}
	}
	eq(names(&sdk.DescribeParametersInput{MaxResults: aws.Int32(1)}), "[/app/a /app/b /app/sub/c /other/d]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("Name", "BeginsWith", "/app")}}), "[/app/a /app/b /app/sub/c]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("Name", "Contains", "sub")}}), "[/app/sub/c]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("Name", "Equals", "/other/d")}}), "[/other/d]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("Path", "Recursive", "/app")}}), "[/app/a /app/b /app/sub/c]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("Path", "OneLevel", "/app")}}), "[/app/a /app/b]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("tag:env", "Equals", "prod")}}), "[/app/b /other/d]")
	eq(names(&sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{f("tag:env", "Equals", "prod"), f("Path", "Recursive", "/app")}}), "[/app/b]")
	eq(names(&sdk.DescribeParametersInput{Filters: []types.ParametersFilter{{Key: types.ParametersFilterKeyName, Values: []string{"/other/d"}}}}), "[/other/d]")

	for _, c := range []struct {
		filter types.ParameterStringFilter
		code   string
	}{
		{f("Bogus", "Equals", "x"), "InvalidFilterKey"},
		{f("Type", "Contains", "x"), "InvalidFilterOption"},
		{types.ParameterStringFilter{Key: aws.String("Type")}, "InvalidFilterValue"},
	} {
		if _, err := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{ParameterFilters: []types.ParameterStringFilter{c.filter}}); code(err) != c.code {
			t.Fatalf("filter %+v = %v, want %s", c.filter, err, c.code)
		}
	}
	if _, err := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{MaxResults: aws.Int32(51)}); code(err) != "ValidationException" {
		t.Fatalf("MaxResults 51 = %v", err)
	}
}

func TestSDKDeleteParameters(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.put(t, "/a", "1", types.ParameterTypeString)
	e.put(t, "/b", "2", types.ParameterTypeString)
	e.put(t, "/c", "3", types.ParameterTypeString)
	if _, err := e.client.DeleteParameter(ctx, &sdk.DeleteParameterInput{Name: aws.String("/a")}); err != nil {
		t.Fatal(err)
	}
	var notFound *types.ParameterNotFound
	if _, err := e.client.DeleteParameter(ctx, &sdk.DeleteParameterInput{Name: aws.String("/a")}); !errors.As(err, &notFound) {
		t.Fatalf("a second delete = %v, want ParameterNotFound", err)
	}
	out, err := e.client.DeleteParameters(ctx, &sdk.DeleteParametersInput{Names: []string{"/b", "/zzz", "/c"}})
	if err != nil || fmt.Sprint(out.DeletedParameters) != "[/b /c]" || fmt.Sprint(out.InvalidParameters) != "[/zzz]" {
		t.Fatalf("DeleteParameters = %+v, %v", out, err)
	}
	// A deleted parameter starts again at version 1, without its history.
	if out := e.put(t, "/a", "again", types.ParameterTypeString); out.Version != 1 {
		t.Fatalf("version after recreate = %d", out.Version)
	}
}

func TestSDKTags(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	if _, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{
		Name: aws.String("/t"), Value: aws.String("v"), Type: types.ParameterTypeString, Tags: []types.Tag{{Key: aws.String("b"), Value: aws.String("2")}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.AddTagsToResource(ctx, &sdk.AddTagsToResourceInput{
		ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/t"),
		Tags: []types.Tag{{Key: aws.String("a"), Value: aws.String("1")}, {Key: aws.String("b"), Value: aws.String("two")}},
	}); err != nil {
		t.Fatal(err)
	}
	list := func() string {
		out, err := e.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/t")})
		if err != nil {
			t.Fatal(err)
		}
		var s []string
		for _, tg := range out.TagList {
			s = append(s, *tg.Key+"="+*tg.Value)
		}
		return strings.Join(s, ",")
	}
	if got := list(); got != "a=1,b=two" {
		t.Fatalf("tags = %s", got)
	}
	if _, err := e.client.RemoveTagsFromResource(ctx, &sdk.RemoveTagsFromResourceInput{
		ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/t"), TagKeys: []string{"a"},
	}); err != nil {
		t.Fatal(err)
	}
	if got := list(); got != "b=two" {
		t.Fatalf("tags = %s", got)
	}
	var badID *types.InvalidResourceId
	if _, err := e.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/none")}); !errors.As(err, &badID) {
		t.Fatalf("tags of a missing parameter = %v, want InvalidResourceId", err)
	}
	var badType *types.InvalidResourceType
	if _, err := e.client.ListTagsForResource(ctx, &sdk.ListTagsForResourceInput{ResourceType: types.ResourceTypeForTaggingManagedInstance, ResourceId: aws.String("mi-1")}); !errors.As(err, &badType) {
		t.Fatalf("tags of a managed instance = %v, want InvalidResourceType", err)
	}
	var many []types.Tag
	for i := range 51 {
		many = append(many, types.Tag{Key: aws.String(fmt.Sprint("k", i)), Value: aws.String("v")})
	}
	var tooMany *types.TooManyTagsError
	if _, err := e.client.AddTagsToResource(ctx, &sdk.AddTagsToResourceInput{ResourceType: types.ResourceTypeForTaggingParameter, ResourceId: aws.String("/t"), Tags: many}); !errors.As(err, &tooMany) {
		t.Fatalf("51 tags = %v, want TooManyTagsError", err)
	}
	// A parameter deleted and created again has no tags.
	if _, err := e.client.DeleteParameter(ctx, &sdk.DeleteParameterInput{Name: aws.String("/t")}); err != nil {
		t.Fatal(err)
	}
	e.put(t, "/t", "v", types.ParameterTypeString)
	if got := list(); got != "" {
		t.Fatalf("tags after recreate = %s", got)
	}
}

func TestOtherOperationsNameThemselves(t *testing.T) {
	e := newEnv(t)
	_, err := e.client.ListDocuments(t.Context(), &sdk.ListDocumentsInput{})
	var ae smithy.APIError
	if !errors.As(err, &ae) || ae.ErrorCode() != "UnsupportedOperation" || !strings.Contains(ae.ErrorMessage(), "ListDocuments") {
		t.Fatalf("err = %v", err)
	}
}

func TestSDKReset(t *testing.T) {
	e := newEnv(t)
	e.put(t, "/gone", "x", types.ParameterTypeString)
	e.svc.Reset()
	var notFound *types.ParameterNotFound
	if _, err := e.client.GetParameter(t.Context(), &sdk.GetParameterInput{Name: aws.String("/gone")}); !errors.As(err, &notFound) {
		t.Fatalf("after Reset = %v", err)
	}
}

func TestSDKPutParameterDataTypes(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	n := 0
	put := func(dataType, value string, typ types.ParameterType, tier types.ParameterTier) (*sdk.PutParameterOutput, error) {
		n++
		return e.client.PutParameter(ctx, &sdk.PutParameterInput{
			Name: aws.String(fmt.Sprintf("/dt/%d", n)), Value: aws.String(value), Type: typ,
			DataType: aws.String(dataType), Tier: tier,
		})
	}
	for _, c := range []struct {
		dataType string
		good     []string
		bad      []string
	}{
		{"aws:region", []string{"us-east-1", "ap-southeast-7"}, []string{"us-east-9", "US-EAST-1"}},
		{"aws:account:id", []string{"111122223333"}, []string{"1111-2222-3333", "11112222333"}},
		{"boolean", []string{"true", "True", "TRUE", "false", "FALSE", "0", "1"}, []string{"tRue", "yes", "2"}},
		{"integer", []string{"443", "-42", "2147483647", "-2147483648", "0"}, []string{"007", "+7", "7.0", "5000000000", "abc"}},
		{"float", []string{"3.14", "-0.5", "1e5", "0", "0.0"}, []string{"NaN", "Infinity", "1e999", "1e-999", "0x1p3", "abc"}},
		{"binary", []string{"101101", "0011"}, []string{"102", "AQID"}},
		{"hostname", []string{"www.example.com", "myhost", "xn--bcher-kva.example"}, []string{"_dmarc.example.com", "192.0.2.1", "-a.example", "a..b"}},
		{"email", []string{"mary_major@example.com"}, []string{"Mary <mary@example.com>", `"mary"@example.com`, "mary@localhost", "mary"}},
		{"ipv4-address", []string{"192.0.2.1"}, []string{"10.0.0.0/16", "192.0.2.1:80", "192.168.001.1", "2001:db8::1"}},
		{"ipv6-address", []string{"2001:db8:0:0:0:0:0:1", "2001:db8::1"}, []string{"[2001:db8::1]", "2001:db8::/32", "fe80::1%eth0", "192.0.2.1"}},
	} {
		for _, v := range c.good {
			if _, err := put(c.dataType, v, types.ParameterTypeString, ""); err != nil {
				t.Errorf("%s %q = %v, want success", c.dataType, v, err)
			}
		}
		for _, v := range c.bad {
			if _, err := put(c.dataType, v, types.ParameterTypeString, ""); code(err) != "ValidationException" {
				t.Errorf("%s %q = %v, want ValidationException", c.dataType, v, err)
			}
		}
	}

	// url, json and jsonc need the advanced tier.
	for _, c := range []struct {
		dataType string
		good     []string
		bad      []string
	}{
		{"url", []string{"https://example.com", "ftp://host/x"}, []string{"mailto:mary@example.com", "file:///etc/passwd", "https://user:pw@example.com", "example.com"}},
		{"json", []string{`{"port": 443}`, `[1, 2]`}, []string{`42`, `"abc"`, `{"a": 1, "a": 2}`, `{"a": 1,}`, strings.Repeat("[", 65) + strings.Repeat("]", 65)}},
		{"jsonc", []string{`{"port": 443 /* HTTPS */}`, "{\n// c\n\"a\": \"//not a comment\"}"}, []string{`{"a": 1,}`, `42 // c`, `{"a": 1 /* open`}},
	} {
		for _, v := range c.good {
			if _, err := put(c.dataType, v, types.ParameterTypeString, types.ParameterTierAdvanced); err != nil {
				t.Errorf("%s %q = %v, want success", c.dataType, v, err)
			}
		}
		for _, v := range c.bad {
			if _, err := put(c.dataType, v, types.ParameterTypeString, types.ParameterTierAdvanced); code(err) != "ValidationException" {
				t.Errorf("%s %q = %v, want ValidationException", c.dataType, v, err)
			}
		}
		if _, err := put(c.dataType, c.good[0], types.ParameterTypeString, types.ParameterTierStandard); code(err) != "ValidationException" {
			t.Errorf("%s in the standard tier = %v, want ValidationException", c.dataType, err)
		}
		if _, err := put(c.dataType, c.good[0], types.ParameterTypeString, ""); code(err) != "ValidationException" {
			t.Errorf("%s in the default tier = %v, want ValidationException", c.dataType, err)
		}
		out, err := put(c.dataType, c.good[0], types.ParameterTypeString, types.ParameterTierIntelligentTiering)
		if err != nil || out.Tier != types.ParameterTierAdvanced {
			t.Errorf("%s with Intelligent-Tiering = %+v, %v, want Advanced", c.dataType, out, err)
		}
	}

	// Parameter types per data type; a StringList has each item checked.
	if _, err := put("email", "a@example.com,b@example.org", types.ParameterTypeStringList, ""); err != nil {
		t.Errorf("email StringList = %v", err)
	}
	if _, err := put("email", "a@example.com,nope", types.ParameterTypeStringList, ""); code(err) != "ValidationException" {
		t.Errorf("email StringList with a bad item = %v", err)
	}
	if _, err := put("integer", "1,2", types.ParameterTypeStringList, ""); code(err) != "ValidationException" {
		t.Errorf("integer StringList = %v, want ValidationException", err)
	}
	if _, err := put("integer", "7", types.ParameterTypeSecureString, ""); err != nil {
		t.Errorf("integer SecureString = %v", err)
	}
	if _, err := put("aws:ssm:integration", `{"description": "hook"}`, types.ParameterTypeString, ""); code(err) != "ValidationException" {
		t.Errorf("aws:ssm:integration String = %v, want ValidationException", err)
	}
	if _, err := put("aws:ssm:integration", `{"description": "hook"}`, types.ParameterTypeSecureString, ""); err != nil {
		t.Errorf("aws:ssm:integration SecureString = %v", err)
	}
	if _, err := put("Integer", "7", types.ParameterTypeString, ""); code(err) != "ValidationException" {
		t.Errorf("an unknown data type = %v", err)
	}

	// The data type of a parameter can change, except to or from
	// aws:ec2:image and aws:ssm:integration.
	e.put(t, "/change", "443", types.ParameterTypeString)
	over := func(dataType, value string) error {
		_, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{Name: aws.String("/change"), Value: aws.String(value), DataType: aws.String(dataType), Overwrite: aws.Bool(true)})
		return err
	}
	if err := over("integer", "443"); err != nil {
		t.Fatalf("text to integer = %v", err)
	}
	if err := over("float", "4.5"); err != nil {
		t.Fatalf("integer to float = %v", err)
	}
	if err := over("float", "x"); code(err) != "ValidationException" {
		t.Fatalf("a bad float on overwrite = %v", err)
	}
	if err := over("", "x"); code(err) != "ValidationException" {
		t.Fatalf("an overwrite keeps the data type float, so x = %v", err)
	}
	if err := over("aws:ec2:image", "ami-12345678"); code(err) != "ValidationException" {
		t.Fatalf("float to aws:ec2:image = %v, want ValidationException", err)
	}
	if err := over("url", "https://example.com"); code(err) != "ValidationException" {
		t.Fatalf("a standard parameter to url = %v, want ValidationException", err)
	}
}

func TestSDKParameterFilterRules(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	for _, p := range []struct {
		name, env string
		tier      types.ParameterTier
		dataType  string
	}{
		{"/app/a", "production", types.ParameterTierStandard, "text"},
		{"/app/b", "prod-eu", types.ParameterTierAdvanced, "integer"},
		{"/app/c", "dev", types.ParameterTierStandard, "text"},
	} {
		_, err := e.client.PutParameter(ctx, &sdk.PutParameterInput{
			Name: aws.String(p.name), Value: aws.String("1"), Type: types.ParameterTypeString, Tier: p.tier, DataType: aws.String(p.dataType),
			Tags: []types.Tag{{Key: aws.String("env"), Value: aws.String(p.env)}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	f := func(key, option string, values ...string) types.ParameterStringFilter {
		out := types.ParameterStringFilter{Key: aws.String(key), Values: values}
		if option != "" {
			out.Option = aws.String(option)
		}
		return out
	}
	describe := func(fs ...types.ParameterStringFilter) (string, error) {
		out, err := e.client.DescribeParameters(ctx, &sdk.DescribeParametersInput{ParameterFilters: fs})
		if err != nil {
			return "", err
		}
		var names []string
		for _, p := range out.Parameters {
			names = append(names, *p.Name)
		}
		return fmt.Sprint(names), nil
	}
	for _, c := range []struct {
		filter types.ParameterStringFilter
		want   string
	}{
		{f("tag:env", "BeginsWith", "prod"), "[/app/a /app/b]"},
		{f("tag:env", "", "dev"), "[/app/c]"},
		{f("Tier", "BeginsWith", "Adv"), "[/app/b]"},
		{f("DataType", "BeginsWith", "int"), "[/app/b]"},
		{f("DataType", "Equals", "text"), "[/app/a /app/c]"},
		{f("Type", "BeginsWith", "Str"), "[/app/a /app/b /app/c]"},
	} {
		got, err := describe(c.filter)
		if err != nil || got != c.want {
			t.Errorf("DescribeParameters %s %v %v = %s, %v, want %s", *c.filter.Key, c.filter.Option, c.filter.Values, got, err, c.want)
		}
	}
	for _, c := range []struct {
		filter types.ParameterStringFilter
		code   string
	}{
		{f("Label", "Equals", "x"), "InvalidFilterKey"},
		{f("tag:env", "Contains", "x"), "InvalidFilterOption"},
		{f("Tier", "Contains", "x"), "InvalidFilterOption"},
		{f("Path", "Equals", "/app"), "InvalidFilterOption"},
		{f("Type", "Equals", strings.Repeat("x", 1025)), "ValidationException"},
	} {
		if _, err := describe(c.filter); code(err) != c.code {
			t.Errorf("DescribeParameters %s %v = %v, want %s", *c.filter.Key, c.filter.Option, err, c.code)
		}
	}

	byPath := func(fs ...types.ParameterStringFilter) (string, error) {
		out, err := e.client.GetParametersByPath(ctx, &sdk.GetParametersByPathInput{Path: aws.String("/app"), ParameterFilters: fs})
		if err != nil {
			return "", err
		}
		var names []string
		for _, p := range out.Parameters {
			names = append(names, *p.Name)
		}
		return fmt.Sprint(names), nil
	}
	if got, err := byPath(f("Type", "BeginsWith", "Str")); err != nil || got != "[/app/a /app/b /app/c]" {
		t.Errorf("GetParametersByPath Type BeginsWith = %s, %v", got, err)
	}
	for _, c := range []struct {
		filter types.ParameterStringFilter
		code   string
	}{
		{f("tag:env", "Equals", "dev"), "InvalidFilterKey"},
		{f("DataType", "Equals", "text"), "InvalidFilterKey"},
		{f("Name", "Equals", "/app/a"), "InvalidFilterKey"},
		{f("Path", "Recursive", "/app"), "InvalidFilterKey"},
		{f("Tier", "Equals", "Standard"), "InvalidFilterKey"},
		{f("Label", "BeginsWith", "x"), "InvalidFilterOption"},
		{f("KeyId", "Contains", "x"), "InvalidFilterOption"},
	} {
		if _, err := byPath(c.filter); code(err) != c.code {
			t.Errorf("GetParametersByPath %s %v = %v, want %s", *c.filter.Key, c.filter.Option, err, c.code)
		}
	}
}
