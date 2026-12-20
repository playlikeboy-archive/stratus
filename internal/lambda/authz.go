package lambda

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/stratus-emulator/stratus/internal/awsapi"
)

// SetAuthorizer turns IAM enforcement on: every operation of the API asks a
// first. It must be called before the service serves requests. Function
// URLs are not part of the API and are never checked.
func (s *Service) SetAuthorizer(a awsapi.Authorizer) { s.authz = a }

// functionRoutes names the operation of a path under functions/<name>, by
// API version, sub-path and method. "/id" marks a path with one more part.
var functionRoutes = map[string]string{
	"2015-03-31  GET":                         "GetFunction",
	"2015-03-31  DELETE":                      "DeleteFunction",
	"2015-03-31 configuration GET":            "GetFunctionConfiguration",
	"2015-03-31 configuration PUT":            "UpdateFunctionConfiguration",
	"2015-03-31 code PUT":                     "UpdateFunctionCode",
	"2015-03-31 invocations POST":             "Invoke",
	"2014-11-13 invoke-async POST":            "InvokeAsync",
	"2015-03-31 versions POST":                "PublishVersion",
	"2015-03-31 versions GET":                 "ListVersionsByFunction",
	"2015-03-31 aliases POST":                 "CreateAlias",
	"2015-03-31 aliases GET":                  "ListAliases",
	"2015-03-31 aliases/id GET":               "GetAlias",
	"2015-03-31 aliases/id PUT":               "UpdateAlias",
	"2015-03-31 aliases/id DELETE":            "DeleteAlias",
	"2015-03-31 policy POST":                  "AddPermission",
	"2015-03-31 policy GET":                   "GetPolicy",
	"2015-03-31 policy/id DELETE":             "RemovePermission",
	"2017-10-31 concurrency PUT":              "PutFunctionConcurrency",
	"2017-10-31 concurrency GET":              "GetFunctionConcurrency",
	"2017-10-31 concurrency DELETE":           "DeleteFunctionConcurrency",
	"2019-09-30 concurrency PUT":              "PutFunctionConcurrency",
	"2019-09-30 concurrency GET":              "GetFunctionConcurrency",
	"2019-09-30 concurrency DELETE":           "DeleteFunctionConcurrency",
	"2019-09-25 event-invoke-config PUT":      "PutFunctionEventInvokeConfig",
	"2019-09-25 event-invoke-config POST":     "UpdateFunctionEventInvokeConfig",
	"2019-09-25 event-invoke-config GET":      "GetFunctionEventInvokeConfig",
	"2019-09-25 event-invoke-config DELETE":   "DeleteFunctionEventInvokeConfig",
	"2019-09-25 event-invoke-config/list GET": "ListFunctionEventInvokeConfigs",
	"2021-10-31 url POST":                     "CreateFunctionUrlConfig",
	"2021-10-31 url GET":                      "GetFunctionUrlConfig",
	"2021-10-31 url PUT":                      "UpdateFunctionUrlConfig",
	"2021-10-31 url DELETE":                   "DeleteFunctionUrlConfig",
	"2021-10-31 urls GET":                     "ListFunctionUrlConfigs",
}

// otherRoutes names the operations of the other paths, by API version,
// collection and method.
var otherRoutes = map[string]string{
	"2015-03-31 functions POST":                  "CreateFunction",
	"2015-03-31 functions GET":                   "ListFunctions",
	"2015-03-31 event-source-mappings POST":      "CreateEventSourceMapping",
	"2015-03-31 event-source-mappings GET":       "ListEventSourceMappings",
	"2015-03-31 event-source-mappings/id GET":    "GetEventSourceMapping",
	"2015-03-31 event-source-mappings/id PUT":    "UpdateEventSourceMapping",
	"2015-03-31 event-source-mappings/id DELETE": "DeleteEventSourceMapping",
	"2017-03-31 tags/id POST":                    "TagResource",
	"2017-03-31 tags/id DELETE":                  "UntagResource",
	"2017-03-31 tags/id GET":                     "ListTags",
	"2016-08-19 account-settings GET":            "GetAccountSettings",
}

// operationOf is the operation of a request, as route finds it, with the
// function or resource its path names and the last part of the path; "" when
// the path and method are no operation.
func operationOf(method string, segs []string) (operation, resource, id string) {
	if len(segs) < 2 {
		return "", "", ""
	}
	api, rest := segs[0], segs[1:]
	if rest[0] == "functions" && len(rest) >= 2 {
		fn, rest := rest[1], rest[2:]
		sub := ""
		if len(rest) > 0 {
			sub = rest[0]
		}
		switch sub {
		case "":
			// Only the function itself: nothing after its name.
		case "aliases", "policy":
			if len(rest) == 2 {
				sub, id = sub+"/id", rest[1]
			} else if len(rest) != 1 {
				return "", "", ""
			}
		case "event-invoke-config":
			if len(rest) == 2 && rest[1] == "list" {
				sub += "/list"
			} else if len(rest) != 1 {
				return "", "", ""
			}
		}
		return functionRoutes[api+" "+sub+" "+method], fn, id
	}
	key := api + " " + rest[0]
	switch {
	case len(rest) == 2:
		key, id = key+"/id", rest[1]
	case len(rest) != 1:
		return "", "", ""
	}
	return otherRoutes[key+" "+method], id, id
}

// authInput is what a request of an operation names.
type authInput struct {
	function  string // the function of the path, as the API takes it
	qualifier string // the Qualifier parameter
	id        string // the last part of the path: an alias, a UUID, an ARN
	tagKeys   []string

	FunctionName string
	Role         string
	Tags         map[string]string
}

// authorization says what IAM authorizes for a request of one operation.
type authorization struct {
	// body tells that the request's body names what is authorized: it is
	// then read whole before the operation runs, as the operation does.
	body bool
	fn   func(s *Service, in *authInput) []awsapi.Access
}

func onAny(action string) authorization {
	return authorization{fn: func(*Service, *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow(action, "*")}
	}}
}

// onFunction is an operation that needs action on the function of the
// path, or on the version or alias a qualifier names.
func onFunction(action string) authorization {
	return authorization{fn: func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.functionAccess(action, in.function, in.qualifier)}
	}}
}

// onAlias is an operation on the alias the path ends with.
func onAlias(action string) authorization {
	return authorization{fn: func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{s.functionAccess(action, in.function, "")}
	}}
}

// onMapping is an operation on the event source mapping of the path.
func onMapping(action string) authorization {
	return authorization{fn: func(s *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow(action, s.identity.ARN("lambda", "event-source-mapping:"+in.id))}
	}}
}

// passRole is the permission to hand an execution role to Lambda.
func passRole(role string) awsapi.Access {
	return awsapi.Allow("iam:PassRole", role).Key("iam:PassedToService", "lambda.amazonaws.com")
}

// authorizations names, for each operation, the IAM actions it needs and
// the resource they are needed on (Service Authorization Reference, AWS
// Lambda). Every operation of the routes has an entry: a test fails when
// one is missing.
var authorizations = map[string]authorization{
	"CreateFunction": {body: true, fn: func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.functionAccess("lambda:CreateFunction", in.FunctionName, "").RequestTags(in.Tags)}
		if in.Role != "" {
			out = append(out, passRole(in.Role))
		}
		if len(in.Tags) > 0 {
			out = append(out, s.functionAccess("lambda:TagResource", in.FunctionName, "").RequestTags(in.Tags))
		}
		return out
	}},
	"ListFunctions":            onAny("lambda:ListFunctions"),
	"GetFunction":              onFunction("lambda:GetFunction"),
	"DeleteFunction":           onFunction("lambda:DeleteFunction"),
	"GetFunctionConfiguration": onFunction("lambda:GetFunctionConfiguration"),
	"UpdateFunctionConfiguration": {body: true, fn: func(s *Service, in *authInput) []awsapi.Access {
		out := []awsapi.Access{s.functionAccess("lambda:UpdateFunctionConfiguration", in.function, "")}
		if in.Role != "" {
			out = append(out, passRole(in.Role))
		}
		return out
	}},
	"UpdateFunctionCode": onFunction("lambda:UpdateFunctionCode"),
	// The action of Invoke is lambda:InvokeFunction.
	"Invoke":                 onFunction("lambda:InvokeFunction"),
	"InvokeAsync":            onFunction("lambda:InvokeAsync"),
	"PublishVersion":         onFunction("lambda:PublishVersion"),
	"ListVersionsByFunction": onFunction("lambda:ListVersionsByFunction"),
	"CreateAlias":            onAlias("lambda:CreateAlias"),
	"ListAliases":            onAlias("lambda:ListAliases"),
	"GetAlias":               onAlias("lambda:GetAlias"),
	"UpdateAlias":            onAlias("lambda:UpdateAlias"),
	"DeleteAlias":            onAlias("lambda:DeleteAlias"),
	"AddPermission":          onFunction("lambda:AddPermission"),
	"GetPolicy":              onFunction("lambda:GetPolicy"),
	"RemovePermission":       onFunction("lambda:RemovePermission"),

	"PutFunctionConcurrency":          onFunction("lambda:PutFunctionConcurrency"),
	"GetFunctionConcurrency":          onFunction("lambda:GetFunctionConcurrency"),
	"DeleteFunctionConcurrency":       onFunction("lambda:DeleteFunctionConcurrency"),
	"PutFunctionEventInvokeConfig":    onFunction("lambda:PutFunctionEventInvokeConfig"),
	"UpdateFunctionEventInvokeConfig": onFunction("lambda:UpdateFunctionEventInvokeConfig"),
	"GetFunctionEventInvokeConfig":    onFunction("lambda:GetFunctionEventInvokeConfig"),
	"DeleteFunctionEventInvokeConfig": onFunction("lambda:DeleteFunctionEventInvokeConfig"),
	"ListFunctionEventInvokeConfigs":  onFunction("lambda:ListFunctionEventInvokeConfigs"),
	"CreateFunctionUrlConfig":         onFunction("lambda:CreateFunctionUrlConfig"),
	"GetFunctionUrlConfig":            onFunction("lambda:GetFunctionUrlConfig"),
	"UpdateFunctionUrlConfig":         onFunction("lambda:UpdateFunctionUrlConfig"),
	"DeleteFunctionUrlConfig":         onFunction("lambda:DeleteFunctionUrlConfig"),
	"ListFunctionUrlConfigs":          onFunction("lambda:ListFunctionUrlConfigs"),

	// Creating a mapping has no resource: the function is a condition key.
	"CreateEventSourceMapping": {body: true, fn: func(s *Service, in *authInput) []awsapi.Access {
		a := awsapi.Allow("lambda:CreateEventSourceMapping", "*")
		if name, qualifier, err := s.parseFunctionRef(in.FunctionName); err == nil {
			arn := s.functionARN(name)
			if qualifier != "" {
				arn += ":" + qualifier
			}
			a = a.Key("lambda:FunctionArn", arn)
		}
		return []awsapi.Access{a}
	}},
	"ListEventSourceMappings":  onAny("lambda:ListEventSourceMappings"),
	"GetEventSourceMapping":    onMapping("lambda:GetEventSourceMapping"),
	"UpdateEventSourceMapping": onMapping("lambda:UpdateEventSourceMapping"),
	"DeleteEventSourceMapping": onMapping("lambda:DeleteEventSourceMapping"),

	// The tagged resource is named by its ARN, in the path.
	"TagResource": {body: true, fn: func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("lambda:TagResource", in.id).RequestTags(in.Tags)}
	}},
	"UntagResource": {fn: func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("lambda:UntagResource", in.id).Key("aws:TagKeys", in.tagKeys...)}
	}},
	"ListTags": {fn: func(_ *Service, in *authInput) []awsapi.Access {
		return []awsapi.Access{awsapi.Allow("lambda:ListTags", in.id)}
	}},
	"GetAccountSettings": onAny("lambda:GetAccountSettings"),
}

// functionAccess is action on the function ref names, as the API takes it
// (a name, a partial or a full ARN, each with an optional qualifier), or on
// its version or alias, with the function's resource policy and tags.
func (s *Service) functionAccess(action, ref, qualifierParam string) awsapi.Access {
	name, qualifier, err := s.resolveRef(ref, qualifierParam)
	if err != nil {
		// Not a function of this account: the operation rejects it.
		if strings.HasPrefix(ref, "arn:") {
			return awsapi.Allow(action, ref)
		}
		return awsapi.Allow(action, s.functionARN(ref))
	}
	arn := s.functionARN(name)
	if qualifier != "" {
		arn += ":" + qualifier
	}
	a := awsapi.Allow(action, arn)
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.functions[name]; ok {
		a = a.With(policyDocument(f.policy)).ResourceTags(f.tags)
	}
	return a
}

// policyDocument is the resource policy the statements make; "" for none.
func policyDocument(statements []statement) string {
	if len(statements) == 0 {
		return ""
	}
	doc, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Id": "default", "Statement": statements}) // plain values always marshal
	return string(doc)
}

// authorize asks the authorizer whether the caller may run the operation.
func (s *Service) authorize(q request, operation, function, id string) error {
	auth, ok := authorizations[operation]
	if !ok {
		return errAccessDenied("stratus has no authorization mapping for the Lambda operation " + operation + ".")
	}
	in := authInput{function: function, qualifier: q.query.Get("Qualifier"), id: id, tagKeys: q.query["tagKeys"]}
	if auth.body {
		body, err := io.ReadAll(http.MaxBytesReader(q.w, q.r.Body, maxRequestBytes))
		if err != nil {
			return bodyError(err)
		}
		q.r.Body = io.NopCloser(bytes.NewReader(body))
		awsapi.DecodeLenient(body, &in)
	}
	if d := s.authz.Authorize(q.r, auth.fn(s, &in)...); d != nil {
		return errAccessDenied(d.Message)
	}
	return nil
}

// bodyError is the error for a body that could not be read.
func bodyError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return errRequestTooLarge("Request must be smaller than 69905067 bytes for the operation")
	}
	return errInvalidRequestContent("The request body could not be read: " + err.Error())
}

// errAccessDenied is Lambda's answer to a request IAM denies.
func errAccessDenied(message string) *awsapi.Error {
	return apiError(http.StatusForbidden, "AccessDeniedException", message)
}
