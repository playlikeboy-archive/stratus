package lambda

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// maxRequestBytes bounds a request body: a zip of 50 MB, base64-encoded in
// JSON.
const maxRequestBytes = 70 * 1024 * 1024

// request is one API call, as an operation sees it.
type request struct {
	w       http.ResponseWriter
	r       *http.Request
	query   url.Values
	baseURL string
}

func (q request) decode(v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(q.w, q.r.Body, maxRequestBytes))
	if err != nil {
		return bodyError(err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, v); err != nil {
		return errInvalidRequestContent("Could not parse request body into json: " + err.Error())
	}
	return nil
}

func (q request) maxItems() int {
	n, _ := strconv.Atoi(q.query.Get("MaxItems"))
	return n
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	segs := splitPath(r.URL.EscapedPath())
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	q := request{w: w, r: r, query: r.URL.Query(), baseURL: scheme + "://" + r.Host}
	status, out, err := s.route(q, r.Method, segs)
	if err != nil {
		writeError(w, err)
		return
	}
	if status == 0 {
		return // the operation wrote its response
	}
	writeJSON(w, status, out)
}

// splitPath splits an escaped path into its unescaped segments, ignoring a
// trailing slash.
func splitPath(p string) []string {
	p = strings.Trim(p, "/")
	if p == "" {
		return nil
	}
	parts := strings.Split(p, "/")
	for i, part := range parts {
		if u, err := url.PathUnescape(part); err == nil {
			parts[i] = u
		}
	}
	return parts
}

// route runs the operation of a method and path. A status of 0 means the
// operation has written its response itself.
func (s *Service) route(q request, method string, segs []string) (int, any, error) {
	unknown := errUnknownOperation(method, q.r.URL.Path)
	if len(segs) < 2 {
		return 0, nil, unknown
	}
	if s.authz != nil {
		// A path the authorizations do not know is no operation, so that
		// nothing runs unchecked.
		operation, resource, id := operationOf(method, segs)
		if operation == "" {
			return 0, nil, unknown
		}
		if err := s.authorize(q, operation, resource, id); err != nil {
			return 0, nil, err
		}
	}
	if s.faults != nil {
		if operation, resource, id := operationOf(method, segs); operation != "" {
			if err := s.fault(q, operation, resource, id); err != nil {
				return 0, nil, err
			}
		}
	}
	api, rest := segs[0], segs[1:]
	switch {
	case rest[0] == "functions" && len(rest) >= 2:
		return s.routeFunction(q, api, method, rest[1], rest[2:])
	case api == "2015-03-31" && rest[0] == "functions" && len(rest) == 1:
		switch method {
		case http.MethodPost:
			var in createFunctionInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.createFunction(in)
			return http.StatusCreated, out, err
		case http.MethodGet:
			out, err := s.listFunctions(q.query.Get("Marker"), q.maxItems(), q.query.Get("FunctionVersion") == "ALL")
			return http.StatusOK, out, err
		}
	case api == "2015-03-31" && rest[0] == "event-source-mappings":
		return s.routeMappings(q, method, rest[1:])
	case api == "2017-03-31" && rest[0] == "tags" && len(rest) == 2:
		return s.routeTags(q, method, rest[1])
	case api == "2016-08-19" && rest[0] == "account-settings" && len(rest) == 1 && method == http.MethodGet:
		return http.StatusOK, s.accountSettings(), nil
	}
	return 0, nil, unknown
}

func (s *Service) routeFunction(q request, api, method, fn string, rest []string) (int, any, error) {
	unknown := errUnknownOperation(method, q.r.URL.Path)
	qualifier := q.query.Get("Qualifier")
	sub := ""
	if len(rest) > 0 {
		sub = rest[0]
	}
	switch api + " " + sub {
	case "2015-03-31 ":
		if len(rest) != 0 {
			break
		}
		switch method {
		case http.MethodGet:
			out, err := s.getFunction(fn, qualifier, q.baseURL)
			return http.StatusOK, out, err
		case http.MethodDelete:
			return http.StatusNoContent, nil, s.deleteFunction(fn, qualifier)
		}
	case "2015-03-31 configuration":
		switch method {
		case http.MethodGet:
			out, err := s.getFunctionConfiguration(fn, qualifier)
			return http.StatusOK, out, err
		case http.MethodPut:
			var in updateConfigurationInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.updateFunctionConfiguration(fn, in)
			return http.StatusOK, out, err
		}
	case "2015-03-31 code":
		if method == http.MethodPut {
			var in updateCodeInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.updateFunctionCode(fn, in)
			return http.StatusOK, out, err
		}
	case "2015-03-31 invocations":
		if method == http.MethodPost {
			return 0, nil, s.invokeOp(q, fn, qualifier)
		}
	case "2014-11-13 invoke-async":
		if method == http.MethodPost {
			body, err := io.ReadAll(io.LimitReader(q.r.Body, maxAsyncPayload+1))
			if err != nil {
				return 0, nil, errInvalidRequestContent(err.Error())
			}
			if _, err := s.InvokeContext(q.r.Context(), fn, body, true, InvokeOptions{}); err != nil {
				return 0, nil, err
			}
			return http.StatusAccepted, map[string]int{"Status": http.StatusAccepted}, nil
		}
	case "2015-03-31 versions":
		switch method {
		case http.MethodPost:
			var in publishVersionInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.publishVersion(fn, in)
			return http.StatusCreated, out, err
		case http.MethodGet:
			out, err := s.listVersions(fn, q.query.Get("Marker"), q.maxItems())
			return http.StatusOK, out, err
		}
	case "2015-03-31 aliases":
		return s.routeAliases(q, method, fn, rest[1:])
	case "2015-03-31 policy":
		switch {
		case len(rest) == 1 && method == http.MethodPost:
			var in addPermissionInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			st, err := s.addPermission(fn, qualifier, in)
			return http.StatusCreated, map[string]string{"Statement": st}, err
		case len(rest) == 1 && method == http.MethodGet:
			out, err := s.getPolicy(fn, qualifier)
			return http.StatusOK, out, err
		case len(rest) == 2 && method == http.MethodDelete:
			return http.StatusNoContent, nil, s.removePermission(fn, qualifier, rest[1], q.query.Get("RevisionId"))
		}
	case "2017-10-31 concurrency", "2019-09-30 concurrency":
		switch method {
		case http.MethodPut:
			var in struct{ ReservedConcurrentExecutions *int }
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.putConcurrency(fn, in.ReservedConcurrentExecutions)
			return http.StatusOK, out, err
		case http.MethodGet:
			out, err := s.getConcurrency(fn)
			return http.StatusOK, out, err
		case http.MethodDelete:
			return http.StatusNoContent, nil, s.deleteConcurrency(fn)
		}
	case "2019-09-25 event-invoke-config":
		if len(rest) == 2 && rest[1] == "list" && method == http.MethodGet {
			out, err := s.listEventInvokeConfigs(fn, q.query.Get("Marker"), q.maxItems())
			return http.StatusOK, out, err
		}
		if len(rest) != 1 {
			break
		}
		switch method {
		case http.MethodPut, http.MethodPost:
			var in eventInvokeConfigInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.putEventInvokeConfig(fn, qualifier, in, method == http.MethodPost)
			return http.StatusOK, out, err
		case http.MethodGet:
			out, err := s.getEventInvokeConfig(fn, qualifier)
			return http.StatusOK, out, err
		case http.MethodDelete:
			return http.StatusNoContent, nil, s.deleteEventInvokeConfig(fn, qualifier)
		}
	case "2021-10-31 url":
		switch method {
		case http.MethodPost:
			var in urlConfigInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.createURLConfig(fn, qualifier, q.baseURL, in)
			return http.StatusCreated, out, err
		case http.MethodGet:
			out, err := s.getURLConfig(fn, qualifier)
			return http.StatusOK, out, err
		case http.MethodPut:
			var in urlConfigInput
			if err := q.decode(&in); err != nil {
				return 0, nil, err
			}
			out, err := s.updateURLConfig(fn, qualifier, in)
			return http.StatusOK, out, err
		case http.MethodDelete:
			return http.StatusNoContent, nil, s.deleteURLConfig(fn, qualifier)
		}
	case "2021-10-31 urls":
		if method == http.MethodGet {
			out, err := s.listURLConfigs(fn, q.query.Get("Marker"), q.maxItems())
			return http.StatusOK, out, err
		}
	}
	return 0, nil, unknown
}

func (s *Service) routeAliases(q request, method, fn string, rest []string) (int, any, error) {
	switch {
	case len(rest) == 0 && method == http.MethodPost:
		var in aliasInput
		if err := q.decode(&in); err != nil {
			return 0, nil, err
		}
		out, err := s.createAlias(fn, in)
		return http.StatusCreated, out, err
	case len(rest) == 0 && method == http.MethodGet:
		out, err := s.listAliases(fn, q.query.Get("FunctionVersion"), q.query.Get("Marker"), q.maxItems())
		return http.StatusOK, out, err
	case len(rest) == 1 && method == http.MethodGet:
		out, err := s.getAlias(fn, rest[0])
		return http.StatusOK, out, err
	case len(rest) == 1 && method == http.MethodPut:
		var in aliasInput
		if err := q.decode(&in); err != nil {
			return 0, nil, err
		}
		out, err := s.updateAlias(fn, rest[0], in)
		return http.StatusOK, out, err
	case len(rest) == 1 && method == http.MethodDelete:
		return http.StatusNoContent, nil, s.deleteAlias(fn, rest[0])
	}
	return 0, nil, errUnknownOperation(method, q.r.URL.Path)
}

func (s *Service) routeTags(q request, method, arn string) (int, any, error) {
	switch method {
	case http.MethodPost:
		var in struct{ Tags map[string]string }
		if err := q.decode(&in); err != nil {
			return 0, nil, err
		}
		return http.StatusNoContent, nil, s.tagResource(arn, in.Tags)
	case http.MethodDelete:
		return http.StatusNoContent, nil, s.untagResource(arn, q.query["tagKeys"])
	case http.MethodGet:
		tags, err := s.listTags(arn)
		return http.StatusOK, map[string]map[string]string{"Tags": tags}, err
	}
	return 0, nil, errUnknownOperation(method, q.r.URL.Path)
}

// invokeOp is Invoke: the payload in, the function's answer out.
func (s *Service) invokeOp(q request, fn, qualifier string) error {
	invocationType := q.r.Header.Get("X-Amz-Invocation-Type")
	limit := int64(maxPayload)
	if invocationType == "Event" {
		limit = maxAsyncPayload
	}
	payload, err := io.ReadAll(io.LimitReader(q.r.Body, limit+1))
	if err != nil {
		return errInvalidRequestContent("The request body could not be read: " + err.Error())
	}
	if int64(len(payload)) > limit {
		return errRequestTooLarge("Request must be smaller than " + strconv.FormatInt(limit, 10) + " bytes for the Invoke operation")
	}
	if len(bytes.TrimSpace(payload)) > 0 && !json.Valid(payload) {
		return errInvalidRequestContent("Could not parse request body into json: Could not parse payload into json: Unexpected character")
	}
	opts := InvokeOptions{Qualifier: qualifier, ClientContext: q.r.Header.Get("X-Amz-Client-Context"),
		LogTail: q.r.Header.Get("X-Amz-Log-Type") == "Tail"}
	switch invocationType {
	case "", "RequestResponse":
		res, err := s.InvokeContext(q.r.Context(), fn, payload, false, opts)
		if err != nil {
			return err
		}
		h := q.w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("X-Amz-Executed-Version", res.ExecutedVersion)
		if res.FunctionError != "" {
			h.Set("X-Amz-Function-Error", res.FunctionError)
		}
		if res.LogResult != "" {
			h.Set("X-Amz-Log-Result", res.LogResult)
		}
		q.w.WriteHeader(http.StatusOK)
		_, _ = q.w.Write(res.Payload)
		return nil
	case "Event":
		res, err := s.InvokeContext(q.r.Context(), fn, payload, true, opts)
		if err != nil {
			return err
		}
		q.w.Header().Set("X-Amzn-RequestId", res.RequestID)
		q.w.WriteHeader(http.StatusAccepted)
		return nil
	case "DryRun":
		if _, err := s.resolveTarget(fn, qualifier); err != nil {
			return err
		}
		q.w.WriteHeader(http.StatusNoContent)
		return nil
	}
	return errInvalidParameter("1 validation error detected: Value '" + invocationType +
		"' at 'invocationType' failed to satisfy constraint: Member must satisfy enum value set: [Event, RequestResponse, DryRun]")
}
