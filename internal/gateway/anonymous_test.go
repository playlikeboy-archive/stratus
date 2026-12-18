package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// anonymousService takes the unsigned requests that name its action.
type anonymousService struct {
	fakeService
	body string
}

func (a *anonymousService) HandlesAnonymous(r *http.Request) bool {
	return r.Method == http.MethodPost && r.FormValue("Action") == "AssumeRoleWithWebIdentity"
}

func (a *anonymousService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.hits++
	a.body = r.PostForm.Get("RoleArn")
}

func TestUnsignedRequestsGoToTheServiceThatTakesThem(t *testing.T) {
	sts := &anonymousService{fakeService: fakeService{name: "sts"}}
	s3 := &fakeService{name: "s3"}
	g := New(sts).WithFallback(s3).Add(s3)

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("Action=AssumeRoleWithWebIdentity&RoleArn=arn"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	g.ServeHTTP(httptest.NewRecorder(), req)
	if sts.hits != 1 || s3.hits != 0 || sts.body != "arn" {
		t.Fatalf("sts hits = %d (form %q), s3 hits = %d; want the request, readable, at sts", sts.hits, sts.body, s3.hits)
	}

	req = httptest.NewRequest(http.MethodPut, "/bucket/key", io.NopCloser(strings.NewReader("bytes")))
	g.ServeHTTP(httptest.NewRecorder(), req)
	if sts.hits != 1 || s3.hits != 1 {
		t.Fatalf("an anonymous S3 request: sts hits = %d, s3 hits = %d", sts.hits, s3.hits)
	}
}
