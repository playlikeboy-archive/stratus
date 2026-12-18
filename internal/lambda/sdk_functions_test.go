package lambda_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

func TestSDKFunctionLifecycle(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	code := zipOf(t, map[string][]byte{"index.js": []byte("exports.handler = async () => 1")}, nil)
	sum := sha256.Sum256(code)

	created, err := e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("orders"), Runtime: types.RuntimeNodejs20x, Handler: aws.String("index.handler"),
		Role: aws.String(role), Code: &types.FunctionCode{ZipFile: code},
		Environment: &types.Environment{Variables: map[string]string{"TABLE": "orders"}},
		Timeout:     aws.Int32(30), MemorySize: aws.Int32(256), Tags: map[string]string{"team": "a"},
		Layers: []string{"arn:aws:lambda:eu-central-1:000000000000:layer:deps:1"},
	})
	if err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	if created.State != types.StateActive || created.LastUpdateStatus != types.LastUpdateStatusSuccessful {
		t.Errorf("State %s, LastUpdateStatus %s; want Active and Successful at once", created.State, created.LastUpdateStatus)
	}
	if aws.ToString(created.CodeSha256) != base64.StdEncoding.EncodeToString(sum[:]) || created.CodeSize != int64(len(code)) {
		t.Errorf("CodeSha256 %s, CodeSize %d; want the zip's", aws.ToString(created.CodeSha256), created.CodeSize)
	}
	if aws.ToString(created.FunctionArn) != "arn:aws:lambda:eu-central-1:000000000000:function:orders" ||
		aws.ToString(created.Version) != "$LATEST" || len(created.Layers) != 1 {
		t.Errorf("CreateFunction = %+v", created)
	}

	_, err = e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("orders"), Runtime: types.RuntimeNodejs20x, Handler: aws.String("index.handler"),
		Role: aws.String(role), Code: &types.FunctionCode{ZipFile: code},
	})
	var conflict *types.ResourceConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("CreateFunction twice: %v, want ResourceConflictException", err)
	}
	_, err = e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("bad"), Runtime: types.RuntimeNodejs20x, Handler: aws.String("index.handler"),
		Role: aws.String(role), Code: &types.FunctionCode{ZipFile: code},
		Environment: &types.Environment{Variables: map[string]string{"AWS_REGION": "x"}},
	})
	var invalid *types.InvalidParameterValueException
	if !errors.As(err, &invalid) {
		t.Errorf("CreateFunction with a reserved variable: %v, want InvalidParameterValueException", err)
	}
	_, err = e.lambda.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("notzip"), Runtime: types.RuntimeProvidedal2023, Handler: aws.String("x"),
		Role: aws.String(role), Code: &types.FunctionCode{ZipFile: []byte("not a zip")},
	})
	if !errors.As(err, &invalid) {
		t.Errorf("CreateFunction with a broken zip: %v, want InvalidParameterValueException", err)
	}

	got, err := e.lambda.GetFunction(ctx, &awslambda.GetFunctionInput{FunctionName: aws.String("orders")})
	if err != nil {
		t.Fatalf("GetFunction: %v", err)
	}
	if got.Tags["team"] != "a" || aws.ToString(got.Code.RepositoryType) != "S3" || got.Configuration.Environment.Variables["TABLE"] != "orders" {
		t.Errorf("GetFunction = %+v", got)
	}
	// The code location serves the zip.
	resp, err := http.Get(aws.ToString(got.Code.Location))
	if err != nil {
		t.Fatalf("downloading the code: %v", err)
	}
	downloaded, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(downloaded) != string(code) {
		t.Errorf("the code location served %d bytes, want the zip", len(downloaded))
	}

	_, err = e.lambda.GetFunction(ctx, &awslambda.GetFunctionInput{FunctionName: aws.String("missing")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("GetFunction of a missing function: %v, want ResourceNotFoundException", err)
	}

	updated, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("arn:aws:lambda:eu-central-1:000000000000:function:orders"),
		Timeout:      aws.Int32(60), Environment: &types.Environment{Variables: map[string]string{"TABLE": "v2"}},
	})
	if err != nil {
		t.Fatalf("UpdateFunctionConfiguration: %v", err)
	}
	if aws.ToInt32(updated.Timeout) != 60 || aws.ToInt32(updated.MemorySize) != 256 || updated.Environment.Variables["TABLE"] != "v2" {
		t.Errorf("UpdateFunctionConfiguration = %+v", updated)
	}
	_, err = e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("orders"), Timeout: aws.Int32(5), RevisionId: aws.String("stale"),
	})
	var precondition *types.PreconditionFailedException
	if !errors.As(err, &precondition) {
		t.Errorf("UpdateFunctionConfiguration with a stale RevisionId: %v, want PreconditionFailedException", err)
	}

	code2 := zipOf(t, map[string][]byte{"index.js": []byte("exports.handler = async () => 2")}, nil)
	newCode, err := e.lambda.UpdateFunctionCode(ctx, &awslambda.UpdateFunctionCodeInput{FunctionName: aws.String("orders"), ZipFile: code2, Publish: true})
	if err != nil {
		t.Fatalf("UpdateFunctionCode: %v", err)
	}
	if aws.ToString(newCode.Version) != "1" || aws.ToString(newCode.CodeSha256) == aws.ToString(created.CodeSha256) {
		t.Errorf("UpdateFunctionCode with Publish = version %s, sha %s", aws.ToString(newCode.Version), aws.ToString(newCode.CodeSha256))
	}

	list, err := e.lambda.ListFunctions(ctx, &awslambda.ListFunctionsInput{})
	if err != nil || len(list.Functions) != 1 || aws.ToString(list.Functions[0].FunctionName) != "orders" {
		t.Fatalf("ListFunctions = %+v, %v", list, err)
	}
	all, err := e.lambda.ListFunctions(ctx, &awslambda.ListFunctionsInput{FunctionVersion: types.FunctionVersionAll})
	if err != nil || len(all.Functions) != 2 {
		t.Fatalf("ListFunctions ALL = %d functions, %v; want $LATEST and version 1", len(all.Functions), err)
	}

	if _, err := e.lambda.DeleteFunction(ctx, &awslambda.DeleteFunctionInput{FunctionName: aws.String("orders")}); err != nil {
		t.Fatalf("DeleteFunction: %v", err)
	}
	if _, err := e.lambda.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{FunctionName: aws.String("orders")}); !errors.As(err, &notFound) {
		t.Errorf("GetFunctionConfiguration after delete: %v, want ResourceNotFoundException", err)
	}
}

func TestSDKFunctionCodeFromS3IsRefusedWithoutS3(t *testing.T) {
	e := newEnv(t)
	_, err := e.lambda.CreateFunction(t.Context(), &awslambda.CreateFunctionInput{
		FunctionName: aws.String("f"), Runtime: types.RuntimeProvidedal2023, Handler: aws.String("x"), Role: aws.String(role),
		Code: &types.FunctionCode{S3Bucket: aws.String("b"), S3Key: aws.String("k")},
	})
	var invalid *types.InvalidParameterValueException
	if !errors.As(err, &invalid) {
		t.Errorf("CreateFunction from S3 without S3: %v, want InvalidParameterValueException", err)
	}
}

func TestSDKVersionsAndAliases(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, echo)
	e.createEndpointFunction(t, "fn", r.URL)

	v1, err := e.lambda.PublishVersion(ctx, &awslambda.PublishVersionInput{FunctionName: aws.String("fn"), Description: aws.String("first")})
	if err != nil || aws.ToString(v1.Version) != "1" || aws.ToString(v1.FunctionArn) != "arn:aws:lambda:eu-central-1:000000000000:function:fn:1" {
		t.Fatalf("PublishVersion = %+v, %v", v1, err)
	}
	again, err := e.lambda.PublishVersion(ctx, &awslambda.PublishVersionInput{FunctionName: aws.String("fn")})
	if err != nil || aws.ToString(again.Version) != "1" {
		t.Errorf("PublishVersion without a change = %v, %v; want version 1 again", aws.ToString(again.Version), err)
	}
	if _, err := e.lambda.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{FunctionName: aws.String("fn"), Timeout: aws.Int32(3)}); err != nil {
		t.Fatal(err)
	}
	v2, err := e.lambda.PublishVersion(ctx, &awslambda.PublishVersionInput{FunctionName: aws.String("fn")})
	if err != nil || aws.ToString(v2.Version) != "2" {
		t.Fatalf("PublishVersion after a change = %+v, %v", v2, err)
	}
	versions, err := e.lambda.ListVersionsByFunction(ctx, &awslambda.ListVersionsByFunctionInput{FunctionName: aws.String("fn")})
	if err != nil || len(versions.Versions) != 3 {
		t.Fatalf("ListVersionsByFunction = %d, %v; want $LATEST, 1 and 2", len(versions.Versions), err)
	}

	alias, err := e.lambda.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("fn"), Name: aws.String("live"), FunctionVersion: aws.String("1")})
	if err != nil || aws.ToString(alias.AliasArn) != "arn:aws:lambda:eu-central-1:000000000000:function:fn:live" {
		t.Fatalf("CreateAlias = %+v, %v", alias, err)
	}
	_, err = e.lambda.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("fn"), Name: aws.String("live"), FunctionVersion: aws.String("1")})
	var conflict *types.ResourceConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("CreateAlias twice: %v, want ResourceConflictException", err)
	}
	_, err = e.lambda.CreateAlias(ctx, &awslambda.CreateAliasInput{FunctionName: aws.String("fn"), Name: aws.String("x"), FunctionVersion: aws.String("9")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("CreateAlias of a missing version: %v, want ResourceNotFoundException", err)
	}
	res, err := e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn:live"), Payload: []byte(`{"a":1}`)})
	if err != nil || aws.ToString(res.ExecutedVersion) != "1" {
		t.Fatalf("Invoke through the alias = %+v, %v; want version 1", res, err)
	}
	res, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn"), Qualifier: aws.String("2"), Payload: []byte(`{}`)})
	if err != nil || aws.ToString(res.ExecutedVersion) != "2" {
		t.Fatalf("Invoke of version 2 = %+v, %v", res, err)
	}
	updated, err := e.lambda.UpdateAlias(ctx, &awslambda.UpdateAliasInput{FunctionName: aws.String("fn"), Name: aws.String("live"),
		FunctionVersion: aws.String("2"), RoutingConfig: &types.AliasRoutingConfiguration{AdditionalVersionWeights: map[string]float64{"1": 0.5}}})
	if err != nil || aws.ToString(updated.FunctionVersion) != "2" || updated.RoutingConfig.AdditionalVersionWeights["1"] != 0.5 {
		t.Fatalf("UpdateAlias = %+v, %v", updated, err)
	}
	cfg, err := e.lambda.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{FunctionName: aws.String("fn"), Qualifier: aws.String("live")})
	if err != nil || aws.ToString(cfg.Version) != "2" || !strings.HasSuffix(aws.ToString(cfg.FunctionArn), ":live") {
		t.Errorf("GetFunctionConfiguration of the alias = %+v, %v", cfg, err)
	}
	_, err = e.lambda.DeleteFunction(ctx, &awslambda.DeleteFunctionInput{FunctionName: aws.String("fn"), Qualifier: aws.String("1")})
	if !errors.As(err, &conflict) {
		t.Errorf("DeleteFunction of a version an alias routes to: %v, want ResourceConflictException", err)
	}
	aliases, err := e.lambda.ListAliases(ctx, &awslambda.ListAliasesInput{FunctionName: aws.String("fn")})
	if err != nil || len(aliases.Aliases) != 1 {
		t.Fatalf("ListAliases = %+v, %v", aliases, err)
	}
	if _, err := e.lambda.DeleteAlias(ctx, &awslambda.DeleteAliasInput{FunctionName: aws.String("fn"), Name: aws.String("live")}); err != nil {
		t.Fatalf("DeleteAlias: %v", err)
	}
	if _, err := e.lambda.GetAlias(ctx, &awslambda.GetAliasInput{FunctionName: aws.String("fn"), Name: aws.String("live")}); !errors.As(err, &notFound) {
		t.Errorf("GetAlias after delete: %v, want ResourceNotFoundException", err)
	}
	if _, err := e.lambda.DeleteFunction(ctx, &awslambda.DeleteFunctionInput{FunctionName: aws.String("fn"), Qualifier: aws.String("1")}); err != nil {
		t.Errorf("DeleteFunction of version 1: %v", err)
	}
}

func TestSDKStoredConfiguration(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, echo)
	e.createEndpointFunction(t, "fn", r.URL)
	arn := "arn:aws:lambda:eu-central-1:000000000000:function:fn"

	// Permissions.
	added, err := e.lambda.AddPermission(ctx, &awslambda.AddPermissionInput{
		FunctionName: aws.String("fn"), StatementId: aws.String("sns"), Action: aws.String("lambda:InvokeFunction"),
		Principal: aws.String("sns.amazonaws.com"), SourceArn: aws.String("arn:aws:sns:eu-central-1:000000000000:t"),
	})
	if err != nil || !strings.Contains(aws.ToString(added.Statement), `"Service":"sns.amazonaws.com"`) {
		t.Fatalf("AddPermission = %+v, %v", added, err)
	}
	_, err = e.lambda.AddPermission(ctx, &awslambda.AddPermissionInput{
		FunctionName: aws.String("fn"), StatementId: aws.String("sns"), Action: aws.String("lambda:InvokeFunction"), Principal: aws.String("*"),
	})
	var conflict *types.ResourceConflictException
	if !errors.As(err, &conflict) {
		t.Errorf("AddPermission of a used statement id: %v, want ResourceConflictException", err)
	}
	policy, err := e.lambda.GetPolicy(ctx, &awslambda.GetPolicyInput{FunctionName: aws.String("fn")})
	if err != nil {
		t.Fatalf("GetPolicy: %v", err)
	}
	var doc struct{ Statement []struct{ Sid string } }
	if err := json.Unmarshal([]byte(aws.ToString(policy.Policy)), &doc); err != nil || len(doc.Statement) != 1 || doc.Statement[0].Sid != "sns" {
		t.Errorf("GetPolicy = %s, %v", aws.ToString(policy.Policy), err)
	}
	if _, err := e.lambda.RemovePermission(ctx, &awslambda.RemovePermissionInput{FunctionName: aws.String("fn"), StatementId: aws.String("sns")}); err != nil {
		t.Fatalf("RemovePermission: %v", err)
	}
	_, err = e.lambda.GetPolicy(ctx, &awslambda.GetPolicyInput{FunctionName: aws.String("fn")})
	var notFound *types.ResourceNotFoundException
	if !errors.As(err, &notFound) {
		t.Errorf("GetPolicy without statements: %v, want ResourceNotFoundException", err)
	}

	// Concurrency.
	if _, err := e.lambda.PutFunctionConcurrency(ctx, &awslambda.PutFunctionConcurrencyInput{FunctionName: aws.String("fn"), ReservedConcurrentExecutions: aws.Int32(5)}); err != nil {
		t.Fatalf("PutFunctionConcurrency: %v", err)
	}
	conc, err := e.lambda.GetFunctionConcurrency(ctx, &awslambda.GetFunctionConcurrencyInput{FunctionName: aws.String("fn")})
	if err != nil || aws.ToInt32(conc.ReservedConcurrentExecutions) != 5 {
		t.Errorf("GetFunctionConcurrency = %+v, %v", conc, err)
	}
	settings, err := e.lambda.GetAccountSettings(ctx, &awslambda.GetAccountSettingsInput{})
	if err != nil || aws.ToInt32(settings.AccountLimit.UnreservedConcurrentExecutions) != 995 || settings.AccountUsage.FunctionCount != 1 {
		t.Errorf("GetAccountSettings = %+v, %v", settings, err)
	}
	if _, err := e.lambda.DeleteFunctionConcurrency(ctx, &awslambda.DeleteFunctionConcurrencyInput{FunctionName: aws.String("fn")}); err != nil {
		t.Fatalf("DeleteFunctionConcurrency: %v", err)
	}
	// Reserved concurrency 0 throttles every invocation.
	if _, err := e.lambda.PutFunctionConcurrency(ctx, &awslambda.PutFunctionConcurrencyInput{FunctionName: aws.String("fn"), ReservedConcurrentExecutions: aws.Int32(0)}); err != nil {
		t.Fatal(err)
	}
	e.lambda = awslambda.New(awslambda.Options{Region: identity.Region, BaseEndpoint: aws.String(e.url), Credentials: creds(), RetryMaxAttempts: 1})
	_, err = e.lambda.Invoke(ctx, &awslambda.InvokeInput{FunctionName: aws.String("fn")})
	var throttled *types.TooManyRequestsException
	if !errors.As(err, &throttled) {
		t.Errorf("Invoke with reserved concurrency 0: %v, want TooManyRequestsException", err)
	}

	// Event invoke configuration.
	put, err := e.lambda.PutFunctionEventInvokeConfig(ctx, &awslambda.PutFunctionEventInvokeConfigInput{
		FunctionName: aws.String("fn"), MaximumRetryAttempts: aws.Int32(1),
		DestinationConfig: &types.DestinationConfig{OnFailure: &types.OnFailure{Destination: aws.String("arn:aws:sqs:eu-central-1:000000000000:failed")}},
	})
	if err != nil || aws.ToInt32(put.MaximumRetryAttempts) != 1 || aws.ToString(put.FunctionArn) != arn+":$LATEST" {
		t.Fatalf("PutFunctionEventInvokeConfig = %+v, %v", put, err)
	}
	upd, err := e.lambda.UpdateFunctionEventInvokeConfig(ctx, &awslambda.UpdateFunctionEventInvokeConfigInput{
		FunctionName: aws.String("fn"), MaximumEventAgeInSeconds: aws.Int32(120),
	})
	if err != nil || aws.ToInt32(upd.MaximumRetryAttempts) != 1 || aws.ToInt32(upd.MaximumEventAgeInSeconds) != 120 ||
		aws.ToString(upd.DestinationConfig.OnFailure.Destination) == "" {
		t.Fatalf("UpdateFunctionEventInvokeConfig = %+v, %v", upd, err)
	}
	listed, err := e.lambda.ListFunctionEventInvokeConfigs(ctx, &awslambda.ListFunctionEventInvokeConfigsInput{FunctionName: aws.String("fn")})
	if err != nil || len(listed.FunctionEventInvokeConfigs) != 1 {
		t.Errorf("ListFunctionEventInvokeConfigs = %+v, %v", listed, err)
	}
	if _, err := e.lambda.DeleteFunctionEventInvokeConfig(ctx, &awslambda.DeleteFunctionEventInvokeConfigInput{FunctionName: aws.String("fn")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.lambda.GetFunctionEventInvokeConfig(ctx, &awslambda.GetFunctionEventInvokeConfigInput{FunctionName: aws.String("fn")}); !errors.As(err, &notFound) {
		t.Errorf("GetFunctionEventInvokeConfig after delete: %v, want ResourceNotFoundException", err)
	}

	// Tags.
	if _, err := e.lambda.TagResource(ctx, &awslambda.TagResourceInput{Resource: aws.String(arn), Tags: map[string]string{"env": "dev"}}); err != nil {
		t.Fatalf("TagResource: %v", err)
	}
	if _, err := e.lambda.UntagResource(ctx, &awslambda.UntagResourceInput{Resource: aws.String(arn), TagKeys: []string{"missing"}}); err != nil {
		t.Fatalf("UntagResource: %v", err)
	}
	tags, err := e.lambda.ListTags(ctx, &awslambda.ListTagsInput{Resource: aws.String(arn)})
	if err != nil || tags.Tags["env"] != "dev" || tags.Tags["stratus:endpoint"] != r.URL {
		t.Errorf("ListTags = %+v, %v", tags, err)
	}

	// Function URLs.
	url, err := e.lambda.CreateFunctionUrlConfig(ctx, &awslambda.CreateFunctionUrlConfigInput{FunctionName: aws.String("fn"), AuthType: types.FunctionUrlAuthTypeNone})
	if err != nil || !strings.HasPrefix(aws.ToString(url.FunctionUrl), e.url+"/_stratus/lambda/url/fn/") {
		t.Fatalf("CreateFunctionUrlConfig = %+v, %v", url, err)
	}
	_, err = e.lambda.CreateFunctionUrlConfig(ctx, &awslambda.CreateFunctionUrlConfigInput{FunctionName: aws.String("fn"), AuthType: types.FunctionUrlAuthTypeNone})
	if !errors.As(err, &conflict) {
		t.Errorf("CreateFunctionUrlConfig twice: %v, want ResourceConflictException", err)
	}
	if _, err := e.lambda.UpdateFunctionUrlConfig(ctx, &awslambda.UpdateFunctionUrlConfigInput{FunctionName: aws.String("fn"), AuthType: types.FunctionUrlAuthTypeAwsIam}); err != nil {
		t.Fatalf("UpdateFunctionUrlConfig: %v", err)
	}
	gotURL, err := e.lambda.GetFunctionUrlConfig(ctx, &awslambda.GetFunctionUrlConfigInput{FunctionName: aws.String("fn")})
	if err != nil || gotURL.AuthType != types.FunctionUrlAuthTypeAwsIam {
		t.Errorf("GetFunctionUrlConfig = %+v, %v", gotURL, err)
	}
	urls, err := e.lambda.ListFunctionUrlConfigs(ctx, &awslambda.ListFunctionUrlConfigsInput{FunctionName: aws.String("fn")})
	if err != nil || len(urls.FunctionUrlConfigs) != 1 {
		t.Errorf("ListFunctionUrlConfigs = %+v, %v", urls, err)
	}
	if _, err := e.lambda.DeleteFunctionUrlConfig(ctx, &awslambda.DeleteFunctionUrlConfigInput{FunctionName: aws.String("fn")}); err != nil {
		t.Fatalf("DeleteFunctionUrlConfig: %v", err)
	}
}

func TestFunctionURLServesTheFunction(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	r := newRIE(t, func(payload []byte) (int, http.Header, string) {
		var event struct {
			RawPath         string            `json:"rawPath"`
			RawQueryString  string            `json:"rawQueryString"`
			Body            string            `json:"body"`
			Headers         map[string]string `json:"headers"`
			RequestContext  struct{ HTTP struct{ Method string } }
			IsBase64Encoded bool `json:"isBase64Encoded"`
		}
		_ = json.Unmarshal(payload, &event)
		out, _ := json.Marshal(map[string]any{
			"statusCode": 201,
			"headers":    map[string]string{"Content-Type": "text/plain", "X-Path": event.RawPath},
			"body":       event.RequestContext.HTTP.Method + " " + event.RawQueryString + " " + event.Body + " " + event.Headers["x-custom"],
			"cookies":    []string{"a=1"},
		})
		return 200, nil, string(out)
	})
	e.createEndpointFunction(t, "web", r.URL)
	url, err := e.lambda.CreateFunctionUrlConfig(ctx, &awslambda.CreateFunctionUrlConfigInput{FunctionName: aws.String("web"), AuthType: types.FunctionUrlAuthTypeNone})
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, aws.ToString(url.FunctionUrl)+"items/7?x=1", strings.NewReader(`{"n":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Custom", "yes")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 201 || resp.Header.Get("X-Path") != "/items/7" || string(body) != `POST x=1 {"n":1} yes` || resp.Header.Get("Set-Cookie") != "a=1" {
		t.Errorf("function URL answered %d %v %q", resp.StatusCode, resp.Header, body)
	}
}
