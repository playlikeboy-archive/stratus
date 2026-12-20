package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"html"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// The UI changes resources through the emulator's own AWS API, in process,
// so that what it does is validated and has the effects a client's call
// would have: S3 notifications, DynamoDB conditions, SQS limits.

// recorder captures a response from the gateway.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) Write(b []byte) (int, error) { return r.body.Write(b) }
func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (s *account) serve(req *http.Request) error {
	_, err := s.exchange(req)
	return err
}

// exchange makes a call and returns the answer, or the AWS error it carries.
func (s *account) exchange(req *http.Request) (*recorder, error) {
	rec := &recorder{header: http.Header{}}
	// The panel acts as the account it shows.
	req = req.WithContext(awsapi.WithCaller(req.Context(), s.caller()))
	s.server.gateway.ServeHTTP(rec, req)
	if rec.status == 0 || rec.status < 300 {
		return rec, nil
	}
	return rec, awsError(rec.body.Bytes())
}

// signAs makes a request look signed for service, the way the gateway tells
// the services of the protocols without a target apart. Nothing checks the
// signature.
func (s *account) signAs(req *http.Request, service string) {
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=stratus-ui/20260101/"+s.identity.Region+"/"+service+
		"/aws4_request, SignedHeaders=host, Signature=0")
}

// callJSONOut makes a call of a JSON-protocol service and decodes its answer
// into out.
func (s *account) callJSONOut(target, contentType string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Amz-Target", target)
	req.Header.Set("Content-Type", contentType)
	rec, err := s.exchange(req)
	if err != nil || out == nil {
		return err
	}
	return json.Unmarshal(rec.body.Bytes(), out)
}

// callQuery makes a call of a query-protocol service (SNS, IAM) and returns
// its XML answer. host is the address the panel was reached at, which SNS
// puts in the URLs it hands to endpoints.
func (s *account) callQuery(host, service, action string, params url.Values) ([]byte, error) {
	form := url.Values{"Action": {action}}
	for k, v := range params {
		form[k] = v
	}
	body := form.Encode()
	req, err := http.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Host = host
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	s.signAs(req, service)
	rec, err := s.exchange(req)
	return rec.body.Bytes(), err
}

// callRESTRaw makes a call of a REST-JSON service (Lambda, Scheduler) with
// a body as it is, and returns the answer whole.
func (s *account) callRESTRaw(service, method, target string, body []byte, header http.Header) (*recorder, error) {
	req, err := http.NewRequest(method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		req.Header[k] = v
	}
	s.signAs(req, service)
	return s.exchange(req)
}

// callRESTOut makes a REST-JSON call and decodes its answer into out.
func (s *account) callRESTOut(service, method, target string, in, out any) error {
	var body []byte
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = b
	}
	rec, err := s.callRESTRaw(service, method, target, body, nil)
	if err != nil || out == nil {
		return err
	}
	return json.Unmarshal(rec.body.Bytes(), out)
}

// callJSON makes a call of a JSON-protocol service: target is the full
// X-Amz-Target, for example "DynamoDB_20120810.PutItem".
func (s *account) callJSON(target, contentType string, in any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Amz-Target", target)
	req.Header.Set("Content-Type", contentType)
	return s.serve(req)
}

// callS3 makes an S3 REST call on a key of a bucket; size is the body's
// length, which S3 needs and a plain reader does not tell.
func (s *account) callS3(method, bucket, key string, body io.Reader, size int64, contentType string) error {
	u := url.URL{Path: "/" + bucket + "/" + key}
	req, err := http.NewRequest(method, u.EscapedPath(), body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return s.serve(req)
}

var xmlMessage = regexp.MustCompile(`<Message>([^<]*)</Message>`)

// awsError reads the message of an AWS error answer, JSON or XML.
func awsError(body []byte) error {
	var j struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
		Upper   string `json:"Message"`
	}
	if json.Unmarshal(body, &j) == nil && (j.Message != "" || j.Upper != "" || j.Type != "") {
		msg := j.Message + j.Upper
		code := j.Type[strings.LastIndex(j.Type, "#")+1:]
		if msg == "" {
			return errors.New(code)
		}
		if code == "" {
			return errors.New(msg)
		}
		return errors.New(code + ": " + msg)
	}
	if m := xmlMessage.FindSubmatch(body); m != nil {
		return errors.New(html.UnescapeString(string(m[1])))
	}
	return errors.New(strings.TrimSpace(string(body)))
}
