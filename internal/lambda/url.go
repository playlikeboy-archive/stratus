package lambda

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// ControlHandler serves ControlPath: the function URLs, at
// url/<function>[:<alias>]/<path>, and the code of functions, at the
// Location GetFunction returns.
func (s *Service) ControlHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, s.controlPath())
		switch {
		case strings.HasPrefix(rest, "url/"):
			s.serveURL(w, r, strings.TrimPrefix(rest, "url/"))
		case strings.HasPrefix(rest, "code/") && r.Method == http.MethodGet:
			s.serveCode(w, r, strings.TrimPrefix(rest, "code/"))
		default:
			http.NotFound(w, r)
		}
	})
}

func (s *Service) serveCode(w http.ResponseWriter, r *http.Request, rest string) {
	name, file, ok := strings.Cut(rest, "/")
	file = strings.TrimSuffix(file, ".zip")
	if !ok {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	found := false
	if f, exists := s.functions[name]; exists {
		found = f.latest.Code.File == file && file != ""
		for _, v := range f.versions {
			found = found || (v.Code.File == file && file != "")
		}
	}
	s.mu.Unlock()
	if !found {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/zip")
	http.ServeFile(w, r, s.codePath(file))
}

func urlError(w http.ResponseWriter, status int, message string) {
	awsapi.WriteJSON(w, "application/json", status, map[string]string{"Message": message})
}

// serveURL invokes a function through its function URL, with the event of
// payload format 2.0, and turns its answer into the HTTP response.
func (s *Service) serveURL(w http.ResponseWriter, r *http.Request, rest string) {
	ref, path, _ := strings.Cut(rest, "/")
	name, qualifier, _ := strings.Cut(ref, ":")
	s.mu.Lock()
	f, ok := s.functions[name]
	if ok {
		_, ok = f.urls[qualifier]
	}
	s.mu.Unlock()
	if !ok {
		urlError(w, http.StatusNotFound, "No function URL is configured for "+ref)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	if err != nil || len(body) > maxPayload {
		urlError(w, http.StatusRequestEntityTooLarge, "Request Entity Too Large")
		return
	}
	event := s.urlEvent(r, "/"+path, body)
	res, err := s.InvokeContext(r.Context(), ref, event, false, InvokeOptions{})
	if err != nil {
		if e, ok := err.(*awsapi.Error); ok && e.Status == http.StatusTooManyRequests {
			urlError(w, http.StatusTooManyRequests, "Rate Exceeded.")
			return
		}
		urlError(w, http.StatusBadGateway, "Internal Server Error: "+err.Error())
		return
	}
	if res.FunctionError != "" {
		urlError(w, http.StatusBadGateway, "Internal Server Error")
		return
	}
	writeURLResponse(w, res.Payload)
}

func (s *Service) urlEvent(r *http.Request, path string, body []byte) []byte {
	headers := map[string]string{}
	var cookies []string
	for k, vs := range r.Header {
		lk := strings.ToLower(k)
		if lk == "cookie" {
			for _, v := range vs {
				for c := range strings.SplitSeq(v, ";") {
					if c = strings.TrimSpace(c); c != "" {
						cookies = append(cookies, c)
					}
				}
			}
			continue
		}
		headers[lk] = strings.Join(vs, ",")
	}
	headers["host"] = r.Host
	var query map[string]string
	if r.URL.RawQuery != "" {
		query = map[string]string{}
		for k, vs := range r.URL.Query() {
			query[k] = strings.Join(vs, ",")
		}
	}
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}
	now := time.Now().UTC()
	id := awsapi.NewID()
	event := map[string]any{
		"version":        "2.0",
		"routeKey":       "$default",
		"rawPath":        path,
		"rawQueryString": r.URL.RawQuery,
		"headers":        headers,
		"requestContext": map[string]any{
			"accountId":    "anonymous",
			"apiId":        "stratus",
			"domainName":   r.Host,
			"domainPrefix": "stratus",
			"http": map[string]string{
				"method": r.Method, "path": path, "protocol": r.Proto, "sourceIp": ip, "userAgent": r.UserAgent(),
			},
			"requestId": id,
			"routeKey":  "$default",
			"stage":     "$default",
			"time":      now.Format("02/Jan/2006:15:04:05 -0700"),
			"timeEpoch": now.UnixMilli(),
		},
		"isBase64Encoded": false,
	}
	if cookies != nil {
		event["cookies"] = cookies
	}
	if query != nil {
		event["queryStringParameters"] = query
	}
	if len(body) > 0 {
		if isText(r.Header.Get("Content-Type")) {
			event["body"] = string(body)
		} else {
			event["body"] = base64.StdEncoding.EncodeToString(body)
			event["isBase64Encoded"] = true
		}
	}
	out, _ := json.Marshal(event) // plain values always marshal
	return out
}

func isText(contentType string) bool {
	if contentType == "" {
		return true
	}
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return strings.HasPrefix(mt, "text/") || strings.HasSuffix(mt, "json") || strings.HasSuffix(mt, "xml") ||
		mt == "application/javascript" || mt == "application/x-www-form-urlencoded"
}

// writeURLResponse writes a function's answer: a response object with a
// statusCode as it describes, anything else as a JSON body with status 200.
func writeURLResponse(w http.ResponseWriter, payload []byte) {
	var resp struct {
		StatusCode      *int              `json:"statusCode"`
		Headers         map[string]string `json:"headers"`
		Body            *string           `json:"body"`
		IsBase64Encoded bool              `json:"isBase64Encoded"`
		Cookies         []string          `json:"cookies"`
	}
	if json.Unmarshal(payload, &resp) != nil || resp.StatusCode == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
		return
	}
	for k, v := range resp.Headers {
		w.Header().Set(k, v)
	}
	for _, c := range resp.Cookies {
		w.Header().Add("Set-Cookie", c)
	}
	var body []byte
	if resp.Body != nil {
		body = []byte(*resp.Body)
		if resp.IsBase64Encoded {
			if decoded, err := base64.StdEncoding.DecodeString(*resp.Body); err == nil {
				body = decoded
			}
		}
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(*resp.StatusCode)
	_, _ = w.Write(body)
}
