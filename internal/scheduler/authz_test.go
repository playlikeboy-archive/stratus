package scheduler

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"testing"
)

// TestEveryOperationHasAnAuthorization fails when the routing runs an
// operation that the routes or the authorizations do not know.
func TestEveryOperationHasAnAuthorization(t *testing.T) {
	// The operations are the cases of the switch in serve.
	file, err := parser.ParseFile(token.NewFileSet(), "handler.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	served := map[string]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		fn, ok := n.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "serve" {
			return true
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if c, ok := n.(*ast.CaseClause); ok {
				for _, e := range c.List {
					if lit, ok := e.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						name, _ := strconv.Unquote(lit.Value)
						served[name] = true
					}
				}
			}
			return true
		})
		return false
	})
	if len(served) == 0 {
		t.Fatal("found no operation in serve")
	}
	routed := map[string]bool{}
	for _, name := range routes {
		routed[name] = true
	}
	for name := range served {
		if !routed[name] {
			t.Errorf("the operation %s has no route", name)
		}
		if _, ok := authorizations[name]; !ok {
			t.Errorf("the operation %s has no entry in authorizations", name)
		}
	}
	for name := range routed {
		if !served[name] {
			t.Errorf("the routes name %s, which serve does not run", name)
		}
	}
	for name := range authorizations {
		if !served[name] {
			t.Errorf("authorizations names %s, which is no operation", name)
		}
	}
}
