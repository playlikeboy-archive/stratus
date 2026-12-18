// Package awsquery serves the AWS query protocol of the services that answer
// in XML, such as IAM and STS: a form-encoded request naming its Action, and
// an <ActionResponse> envelope around an <ActionResult> element.
package awsquery

import (
	"bytes"
	"encoding/xml"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// maxRequestBytes bounds a request body: the largest IAM and STS parameters,
// policy documents and SAML assertions, are well under it.
const maxRequestBytes = 1 << 20

// TimeFormat is the ISO 8601 form of the timestamps of the query protocol.
const TimeFormat = "2006-01-02T15:04:05Z"

// Time formats t for a response.
func Time(t time.Time) string { return t.UTC().Format(TimeFormat) }

// List is a list member of a response: <Name><member>…</member></Name>. The
// element is written even when the list is empty, as AWS does.
type List[T any] struct {
	Member []T `xml:"member"`
}

// Members wraps items as a List.
func Members[T any](items []T) List[T] { return List[T]{Member: items} }

// Request is the decoded form of a query-protocol request.
type Request struct {
	HTTP   *http.Request
	Action string
	Form   url.Values
}

// ReadRequest decodes the parameters of r, from its body and its URL.
func ReadRequest(w http.ResponseWriter, r *http.Request) (*Request, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	if err := r.ParseForm(); err != nil {
		return nil, &awsapi.Error{Status: http.StatusBadRequest, Code: "MalformedQueryString",
			Message: "The request body could not be read or is too large."}
	}
	return &Request{HTTP: r, Action: r.Form.Get("Action"), Form: r.Form}, nil
}

// String returns the parameter name, empty when absent.
func (q *Request) String(name string) string { return q.Form.Get(name) }

// Has reports whether the parameter name is present.
func (q *Request) Has(name string) bool { return q.Form.Has(name) }

// Optional returns the parameter name, nil when absent.
func (q *Request) Optional(name string) *string {
	if !q.Form.Has(name) {
		return nil
	}
	v := q.Form.Get(name)
	return &v
}

// Int returns the integer parameter name; ok is false when it is absent.
func (q *Request) Int(name string) (n int, ok bool, err error) {
	if !q.Form.Has(name) {
		return 0, false, nil
	}
	n, err = strconv.Atoi(q.Form.Get(name))
	if err != nil {
		return 0, true, &awsapi.Error{Status: http.StatusBadRequest, Code: "ValidationError",
			Message: "Invalid value for parameter " + name + ": not an integer."}
	}
	return n, true, nil
}

// Bool returns the boolean parameter name, false when absent.
func (q *Request) Bool(name string) bool { return q.Form.Get(name) == "true" }

// Strings returns the list parameter name: name.member.1, name.member.2, …
func (q *Request) Strings(name string) []string {
	var out []string
	for i := 1; ; i++ {
		key := name + ".member." + strconv.Itoa(i)
		if !q.Form.Has(key) {
			return out
		}
		out = append(out, q.Form.Get(key))
	}
}

// Structs returns the list of structures name: for each index, the fields
// given as name.member.N.Field.
func (q *Request) Structs(name string, fields ...string) []map[string]string {
	var out []map[string]string
	for i := 1; ; i++ {
		prefix := name + ".member." + strconv.Itoa(i) + "."
		item := map[string]string{}
		for _, f := range fields {
			if q.Form.Has(prefix + f) {
				item[f] = q.Form.Get(prefix + f)
			}
		}
		if len(item) == 0 {
			return out
		}
		out = append(out, item)
	}
}

// AccessKey is the access key id the request was signed with, from its
// Authorization header or, for a presigned URL, its X-Amz-Credential; empty
// for an unsigned request. The signature itself is never checked.
func (q *Request) AccessKey() string {
	credential := ""
	if _, rest, ok := strings.Cut(q.HTTP.Header.Get("Authorization"), "Credential="); ok {
		credential = rest
	} else {
		credential = q.HTTP.URL.Query().Get("X-Amz-Credential")
	}
	key, _, _ := strings.Cut(credential, "/")
	return strings.TrimSpace(key)
}

// WriteResult writes the response of action with result as its Result
// element; a nil result writes an envelope with metadata only.
func WriteResult(w http.ResponseWriter, namespace, action string, result any) {
	var b bytes.Buffer
	b.WriteString(xml.Header)
	b.WriteString("<" + action + `Response xmlns="` + namespace + `">`)
	if result != nil {
		if err := xml.NewEncoder(&b).EncodeElement(result, xml.StartElement{Name: xml.Name{Local: action + "Result"}}); err != nil {
			WriteError(w, namespace, &awsapi.Error{Status: http.StatusInternalServerError, Code: "ServiceFailure", Message: err.Error()})
			return
		}
	}
	b.WriteString("<ResponseMetadata><RequestId>" + requestID(w) + "</RequestId></ResponseMetadata>")
	b.WriteString("</" + action + "Response>")
	w.Header().Set("Content-Type", "text/xml")
	_, _ = w.Write(b.Bytes())
}

// WriteError writes err in the query protocol's error envelope. An error that
// is not an *awsapi.Error is a fault of the emulator.
func WriteError(w http.ResponseWriter, namespace string, err error) {
	var apiErr *awsapi.Error
	if !errors.As(err, &apiErr) {
		apiErr = &awsapi.Error{Status: http.StatusInternalServerError, Code: "ServiceFailure", Message: err.Error()}
	}
	fault := "Sender"
	if apiErr.Status >= http.StatusInternalServerError {
		fault = "Receiver"
	}
	code := apiErr.Code
	if apiErr.QueryCode != "" {
		code = apiErr.QueryCode
	}
	var b bytes.Buffer
	b.WriteString(xml.Header)
	b.WriteString(`<ErrorResponse xmlns="` + namespace + `"><Error><Type>` + fault + "</Type><Code>" +
		escape(code) + "</Code><Message>" + escape(apiErr.Message) + "</Message></Error><RequestId>" +
		requestID(w) + "</RequestId></ErrorResponse>")
	w.Header().Set("Content-Type", "text/xml")
	w.WriteHeader(apiErr.Status)
	_, _ = w.Write(b.Bytes())
}

func requestID(w http.ResponseWriter) string {
	if id := w.Header().Get(awsapi.RequestIDHeader); id != "" {
		return id
	}
	id := awsapi.NewID()
	w.Header().Set(awsapi.RequestIDHeader, id)
	return id
}

func escape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// IsAnonymousAction reports whether r is an unsigned query-protocol request
// for one of actions, sent as a form POST or a GET with the Action in its URL.
// It parses the form, which stays readable by the handler.
func IsAnonymousAction(r *http.Request, actions ...string) bool {
	if r.Header.Get("Authorization") != "" || r.URL.Query().Has("X-Amz-Credential") {
		return false
	}
	action := r.URL.Query().Get("Action")
	if action == "" {
		if r.Method != http.MethodPost || !strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") {
			return false
		}
		if r.URL.Path != "/" && r.URL.Path != "" {
			return false
		}
		r.Body = http.MaxBytesReader(nil, r.Body, maxRequestBytes)
		if err := r.ParseForm(); err != nil {
			return false
		}
		action = r.PostForm.Get("Action")
	}
	for _, a := range actions {
		if a == action {
			return true
		}
	}
	return false
}
