package lambda

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"sort"
	"strings"
	"testing"
)

// routedHandlers are the methods the routing functions call to run an
// operation, with the operations each one runs.
var routedHandlers = map[string][]string{
	"createFunction":              {"CreateFunction"},
	"listFunctions":               {"ListFunctions"},
	"getFunction":                 {"GetFunction"},
	"deleteFunction":              {"DeleteFunction"},
	"getFunctionConfiguration":    {"GetFunctionConfiguration"},
	"updateFunctionConfiguration": {"UpdateFunctionConfiguration"},
	"updateFunctionCode":          {"UpdateFunctionCode"},
	"invokeOp":                    {"Invoke"},
	"InvokeContext":               {"InvokeAsync"},
	"publishVersion":              {"PublishVersion"},
	"listVersions":                {"ListVersionsByFunction"},
	"createAlias":                 {"CreateAlias"},
	"listAliases":                 {"ListAliases"},
	"getAlias":                    {"GetAlias"},
	"updateAlias":                 {"UpdateAlias"},
	"deleteAlias":                 {"DeleteAlias"},
	"addPermission":               {"AddPermission"},
	"getPolicy":                   {"GetPolicy"},
	"removePermission":            {"RemovePermission"},
	"putConcurrency":              {"PutFunctionConcurrency"},
	"getConcurrency":              {"GetFunctionConcurrency"},
	"deleteConcurrency":           {"DeleteFunctionConcurrency"},
	"putEventInvokeConfig":        {"PutFunctionEventInvokeConfig", "UpdateFunctionEventInvokeConfig"},
	"getEventInvokeConfig":        {"GetFunctionEventInvokeConfig"},
	"deleteEventInvokeConfig":     {"DeleteFunctionEventInvokeConfig"},
	"listEventInvokeConfigs":      {"ListFunctionEventInvokeConfigs"},
	"createURLConfig":             {"CreateFunctionUrlConfig"},
	"getURLConfig":                {"GetFunctionUrlConfig"},
	"updateURLConfig":             {"UpdateFunctionUrlConfig"},
	"deleteURLConfig":             {"DeleteFunctionUrlConfig"},
	"listURLConfigs":              {"ListFunctionUrlConfigs"},
	"createMapping":               {"CreateEventSourceMapping"},
	"listMappings":                {"ListEventSourceMappings"},
	"getMapping":                  {"GetEventSourceMapping"},
	"updateMapping":               {"UpdateEventSourceMapping"},
	"deleteMapping":               {"DeleteEventSourceMapping"},
	"tagResource":                 {"TagResource"},
	"untagResource":               {"UntagResource"},
	"listTags":                    {"ListTags"},
	"accountSettings":             {"GetAccountSettings"},
}

// routingCalls are the methods of the service that the functions named
// route* call, read from the source.
func routingCalls(t *testing.T) []string {
	t.Helper()
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(fi fs.FileInfo) bool { return !strings.HasSuffix(fi.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv == nil || !strings.HasPrefix(fn.Name.Name, "route") {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok {
						if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
							if x, ok := sel.X.(*ast.Ident); ok && x.Name == "s" {
								seen[sel.Sel.Name] = true
							}
						}
					}
					return true
				})
			}
		}
	}
	var names []string
	for name := range seen {
		if !strings.HasPrefix(name, "route") && name != "authorize" && name != "fault" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// TestEveryOperationHasAnAuthorization fails when the routing runs an
// operation that the authorizations do not know: with enforcement on, such
// an operation would be answered as unknown.
func TestEveryOperationHasAnAuthorization(t *testing.T) {
	operations := map[string]bool{}
	for _, handler := range routingCalls(t) {
		names, ok := routedHandlers[handler]
		if !ok {
			t.Errorf("the routing calls %s, which routedHandlers does not name: add its operation there, to the routes and to authorizations", handler)
		}
		for _, name := range names {
			operations[name] = true
		}
	}
	routed := map[string]bool{}
	for _, table := range []map[string]string{functionRoutes, otherRoutes} {
		for _, name := range table {
			routed[name] = true
		}
	}
	for name := range operations {
		if !routed[name] {
			t.Errorf("the operation %s has no route in functionRoutes or otherRoutes", name)
		}
		if _, ok := authorizations[name]; !ok {
			t.Errorf("the operation %s has no entry in authorizations", name)
		}
	}
	for name := range routed {
		if !operations[name] {
			t.Errorf("the routes name %s, which the routing does not run", name)
		}
	}
	for name := range authorizations {
		if !operations[name] {
			t.Errorf("authorizations names %s, which is no operation", name)
		}
	}
}

// TestOperationOf checks the operation of a request of each kind of path.
func TestOperationOf(t *testing.T) {
	for _, tc := range []struct{ method, path, operation, resource, id string }{
		{"POST", "/2015-03-31/functions", "CreateFunction", "", ""},
		{"GET", "/2015-03-31/functions/", "ListFunctions", "", ""},
		{"GET", "/2015-03-31/functions/f", "GetFunction", "f", ""},
		{"DELETE", "/2015-03-31/functions/f", "DeleteFunction", "f", ""},
		{"PUT", "/2015-03-31/functions/f/configuration", "UpdateFunctionConfiguration", "f", ""},
		{"PUT", "/2015-03-31/functions/f/code", "UpdateFunctionCode", "f", ""},
		{"POST", "/2015-03-31/functions/f/invocations", "Invoke", "f", ""},
		{"POST", "/2014-11-13/functions/f/invoke-async/", "InvokeAsync", "f", ""},
		{"POST", "/2015-03-31/functions/f/versions", "PublishVersion", "f", ""},
		{"GET", "/2015-03-31/functions/f/aliases", "ListAliases", "f", ""},
		{"PUT", "/2015-03-31/functions/f/aliases/live", "UpdateAlias", "f", "live"},
		{"POST", "/2015-03-31/functions/f/policy", "AddPermission", "f", ""},
		{"DELETE", "/2015-03-31/functions/f/policy/sid", "RemovePermission", "f", "sid"},
		{"PUT", "/2017-10-31/functions/f/concurrency", "PutFunctionConcurrency", "f", ""},
		{"GET", "/2019-09-30/functions/f/concurrency", "GetFunctionConcurrency", "f", ""},
		{"POST", "/2019-09-25/functions/f/event-invoke-config", "UpdateFunctionEventInvokeConfig", "f", ""},
		{"GET", "/2019-09-25/functions/f/event-invoke-config/list", "ListFunctionEventInvokeConfigs", "f", ""},
		{"POST", "/2021-10-31/functions/f/url", "CreateFunctionUrlConfig", "f", ""},
		{"GET", "/2021-10-31/functions/f/urls", "ListFunctionUrlConfigs", "f", ""},
		{"POST", "/2015-03-31/event-source-mappings", "CreateEventSourceMapping", "", ""},
		{"GET", "/2015-03-31/event-source-mappings/u-1", "GetEventSourceMapping", "u-1", "u-1"},
		{"POST", "/2017-03-31/tags/arn:aws:lambda:us-east-1:000000000000:function:f", "TagResource",
			"arn:aws:lambda:us-east-1:000000000000:function:f", "arn:aws:lambda:us-east-1:000000000000:function:f"},
		{"GET", "/2016-08-19/account-settings", "GetAccountSettings", "", ""},
		{"PATCH", "/2015-03-31/functions/f", "", "f", ""},
		{"GET", "/2015-03-31/functions/f/aliases/a/b", "", "", ""},
		{"GET", "/2015-03-31/nothing", "", "", ""},
	} {
		operation, resource, id := operationOf(tc.method, splitPath(tc.path))
		if operation != tc.operation || (operation != "" && (resource != tc.resource || id != tc.id)) {
			t.Errorf("%s %s: got %q on %q, id %q; want %q on %q, id %q", tc.method, tc.path,
				operation, resource, id, tc.operation, tc.resource, tc.id)
		}
	}
}
