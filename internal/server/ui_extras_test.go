package server

import (
	"bytes"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// s3Put sends a PUT of an S3 subresource of a bucket, as a client would.
func s3Put(t *testing.T, srv *Server, bucket, query, body string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPut, "/"+bucket+"?"+query, bytes.NewReader([]byte(body)))
	req.ContentLength = int64(len(body))
	srv.signAs(req, "s3")
	if _, err := srv.exchange(req); err != nil {
		t.Fatalf("PUT ?%s: %v", query, err)
	}
}

func TestUITableShowsItsStreamAndTags(t *testing.T) {
	srv, ts := newUIServer(t)
	arn := srv.targets.DynamoDB.Table
	info, _ := arn("locks")
	for target, in := range map[string]any{
		"UpdateTable": map[string]any{"TableName": "locks", "StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}},
	} {
		if err := srv.callJSON("DynamoDB_20120810."+target, dynamoJSON, in); err != nil {
			t.Fatalf("%s: %v", target, err)
		}
	}
	if err := srv.callJSON("DynamoDB_20120810.TagResource", dynamoJSON, map[string]any{"ResourceArn": info.ARN, "Tags": []map[string]string{{"Key": "team", "Value": "<b>core</b>"}}}); err != nil {
		t.Fatal(err)
	}
	op(t, ts.URL, "/_stratus/ui/dynamodb/locks/put", url.Values{"item": {`{"id": {"S": "lock-1"}, "owner": {"S": "w1"}}`}})
	op(t, ts.URL, "/_stratus/ui/dynamodb/locks/put", url.Values{"item": {`{"id": {"S": "lock-1"}, "owner": {"S": "w2"}}`}})

	code, page := get(t, ts.URL+"/_stratus/ui/dynamodb/locks")
	if code != http.StatusOK {
		t.Fatalf("the table page = %d", code)
	}
	mustContain(t, "the table page", page, "On · New and old images", "<code>team</code> = <code>&lt;b&gt;core&lt;/b&gt;</code>",
		"Stream · the latest 2 records", "INSERT", "MODIFY", "Old image", "New image", `&#34;w2&#34;`)
	if strings.Index(page, "MODIFY") > strings.Index(page, "INSERT") {
		t.Error("the stream records are not newest first")
	}
}

func TestUIStreamShowsConsumersAndLineage(t *testing.T) {
	srv, ts := newUIServer(t)
	info, _ := srv.targets.Kinesis.Stream("events")
	parent := info.Shards[0].ID
	if err := srv.callJSON("Kinesis_20131202.SplitShard", kinesisJSON, map[string]string{"StreamName": "events", "ShardToSplit": parent,
		"NewStartingHashKey": "170141183460469231731687303715884105728"}); err != nil {
		t.Fatalf("SplitShard: %v", err)
	}
	body := op(t, ts.URL, "/_stratus/ui/kinesis/events/register-consumer", url.Values{"consumer": {"analytics"}})
	mustContain(t, "the register answer", body, "Registered consumer analytics.", "Consumers", "analytics", "Deregister")
	_, page := get(t, ts.URL+"/_stratus/ui/kinesis/events")
	mustContain(t, "the stream page", page, `<span class="badge">closed</span>`, "<th>Parents</th>", ">"+parent+"</td>")
	if strings.Count(page, parent) < 3 { // its row and both children's
		t.Errorf("the children do not name their parent")
	}
	body = op(t, ts.URL, "/_stratus/ui/kinesis/events/deregister-consumer", url.Values{"consumer": {"analytics"}})
	mustContain(t, "the deregister answer", body, "Deregistered consumer analytics.")
	for _, path := range []string{"/_stratus/ui/kinesis/events/register-consumer", "/_stratus/ui/kinesis/events/deregister-consumer"} {
		if code, _ := uiPost(t, ts.URL+path, nil, false); code != http.StatusForbidden {
			t.Errorf("POST %s without HX-Request = %d", path, code)
		}
	}
}

func TestUIMachineVersionsAndAliases(t *testing.T) {
	srv, ts := newUIServer(t)
	base := ts.URL + "/_stratus/ui/states/hello"
	body := op(t, ts.URL, "/_stratus/ui/states/hello/publish", url.Values{"description": {"first"}})
	mustContain(t, "the publish answer", body, "Published version 1.", "Versions", "No aliases.")
	if err := srv.callJSON("AWSStepFunctions.UpdateStateMachine", sfnJSON, map[string]string{"stateMachineArn": srv.targets.SFN.StateMachineARN("hello"),
		"definition": `{"StartAt": "Wait", "States": {"Wait": {"Type": "Pass", "End": true}}}`}); err != nil {
		t.Fatal(err)
	}
	mustContain(t, "the second publish", op(t, ts.URL, "/_stratus/ui/states/hello/publish", nil), "Published version 2.")
	body = op(t, ts.URL, "/_stratus/ui/states/hello/alias", url.Values{"alias": {"prod"}, "version": {"1"}, "description": {"<i>live</i>"}})
	mustContain(t, "the alias answer", body, "Created alias prod.", "version <b>1</b> 100%", "&lt;i&gt;live&lt;/i&gt;")
	body = op(t, ts.URL, "/_stratus/ui/states/hello/alias", url.Values{"alias": {"prod"}, "version": {"1"}, "second": {"2"}, "weight": {"10"}})
	mustContain(t, "the alias update", body, "Updated alias prod.", "version <b>1</b> 90%, version <b>2</b> 10%")
	if body := op(t, ts.URL, "/_stratus/ui/states/hello/alias", url.Values{"alias": {"prod"}, "version": {"1"}, "second": {"2"}, "weight": {"100"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a share of 100%% should fail: %.200s", body)
	}

	// Executions start from a version or an alias.
	for _, run := range []string{"2", "prod"} {
		body = op(t, ts.URL, "/_stratus/ui/states/hello/start", url.Values{"execution": {"from-" + run}, "run": {run}})
		mustContain(t, "the start from "+run, body, "Started an execution.", "from-"+run)
	}
	if body := op(t, ts.URL, "/_stratus/ui/states/hello/start", url.Values{"run": {"nope"}}); !strings.Contains(body, "Failed:") {
		t.Errorf("a start from a missing alias should fail: %.200s", body)
	}

	body = op(t, ts.URL, "/_stratus/ui/states/hello/delete-alias", url.Values{"alias": {"prod"}})
	mustContain(t, "the alias delete", body, "Deleted alias prod.", "No aliases.")
	body = op(t, ts.URL, "/_stratus/ui/states/hello/delete-version", url.Values{"version": {"1"}})
	mustContain(t, "the version delete", body, "Deleted version 1.")
	_, page := get(t, base)
	mustContain(t, "the machine page", page, "Publish a version", "Create or move an alias", `name="run"`)
	for _, path := range []string{"publish", "alias", "delete-alias", "delete-version"} {
		if code, _ := uiPost(t, base+"/"+path, nil, false); code != http.StatusForbidden {
			t.Errorf("POST %s without HX-Request = %d", path, code)
		}
	}
}

func TestUIBucketShowsItsStoredConfiguration(t *testing.T) {
	srv, ts := newUIServer(t)
	_, page := get(t, ts.URL+"/_stratus/ui/s3/files")
	mustContain(t, "a plain bucket's page", page, "Object lock</dt><dd>Off", "Default: the owner has full control")
	if strings.Contains(page, "Stored configuration") {
		t.Error("a plain bucket shows a stored configuration")
	}
	s3Put(t, srv, "files", "cors", `<CORSConfiguration><CORSRule><ID>web</ID><AllowedOrigin>https://&lt;app&gt;.example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><MaxAgeSeconds>600</MaxAgeSeconds></CORSRule></CORSConfiguration>`)
	s3Put(t, srv, "files", "policy", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::files/*"}]}`)
	s3Put(t, srv, "files", "website", `<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>`)
	_, page = get(t, ts.URL+"/_stratus/ui/s3/files")
	mustContain(t, "the bucket page", page, "Stored configuration · 1 CORS rules · policy · website", "https://&lt;app&gt;.example.com",
		"10 minutes", "Bucket policy", `&#34;Action&#34;: &#34;s3:GetObject&#34;`, "&lt;Suffix&gt;index.html&lt;/Suffix&gt;")
}
