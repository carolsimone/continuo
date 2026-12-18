package streams_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// bindingMethods are the call names that bind a port: portbind.Listen and
// portbind.ListenAddr, pkgmetrics.Listen and a server adapter's Listen step,
// and the stdlib calls that bind and serve in one go.
var bindingMethods = map[string]bool{
	"Listen":            true,
	"ListenAddr":        true,
	"ListenAndServe":    true,
	"ListenAndServeTLS": true,
}

// startupDialers are the calls with which a component's main opens its first
// outgoing connections: Postgres, Redis, object storage, Neo4j, another
// component's gRPC server and the Kubernetes API.
var startupDialers = map[string]bool{
	"pkgdb.Connect":                      true,
	"pkgredis.Connect":                   true,
	"pkgredis.NewClient":                 true,
	"objectstore.New":                    true,
	"grpc.NewClient":                     true,
	"neo4jinfra.NewNeo4jClientWithRetry": true,
	"kubernetesClient":                   true,
	"grpccarrier.New":                    true,
}

// mainsWithoutStartupDial are the components whose main opens no outgoing
// connection while it starts: egress-proxy dials only for the requests it
// forwards.
var mainsWithoutStartupDial = map[string]bool{
	"egress-proxy": true,
}

// TestComponentsListenBeforeTheyDial holds every component to one startup
// order: main binds every port it listens on before it opens any outgoing
// connection.
//
// Linux gives an outgoing connection a local port from 32768–60999, the range
// the gRPC ports 50051–50058 lie in. A component that connects to Postgres or
// Redis before it binds its gRPC port can find that port taken by one of its
// own connections, and stops with "address already in use". A port bound
// first is never handed to an outgoing connection.
//
// For each component's main.go, found by glob, it fails a call that binds a
// port (see bindingMethods) inside a function literal or as the call of a go or
// defer statement, since those bind at no fixed point or only when main
// returns; a bind that comes after the first call of
// startupDialers; and a main with no bind, or with no startup dial unless
// mainsWithoutStartupDial names it, so a renamed dialer cannot pass unseen.
func TestComponentsListenBeforeTheyDial(t *testing.T) {
	root := repoRootFromTest(t)
	mains, err := filepath.Glob(filepath.Join(root, "*", "main.go"))
	if err != nil {
		t.Fatalf("glob main.go: %v", err)
	}
	if len(mains) == 0 {
		t.Fatal("no component main.go files found one level under the repo root")
	}
	fset := token.NewFileSet()
	for _, path := range mains {
		component := filepath.Base(filepath.Dir(path))
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		mainFn := funcDecl(f, "main")
		if mainFn == nil {
			t.Errorf("%s: no func main", path)
			continue
		}
		for _, msg := range listenFirstViolations(fset, mainFn, mainsWithoutStartupDial[component]) {
			t.Errorf("%s: %s", path, msg)
		}
	}
}

// listenFirstViolations checks one main function and describes each place it
// breaks the listen-first order.
func listenFirstViolations(fset *token.FileSet, mainFn *ast.FuncDecl, noStartupDial bool) []string {
	type call struct {
		name string
		pos  token.Pos
	}
	var binds, dials []call
	var violations []string
	// later holds the calls a go or defer statement makes itself: they run at
	// no fixed point, or only when main returns.
	later := map[*ast.CallExpr]bool{}
	var walk func(n ast.Node, inLiteral bool)
	walk = func(n ast.Node, inLiteral bool) {
		ast.Inspect(n, func(node ast.Node) bool {
			if lit, ok := node.(*ast.FuncLit); ok && node != n {
				walk(lit.Body, true)
				return false
			}
			switch stmt := node.(type) {
			case *ast.GoStmt:
				later[stmt.Call] = true
			case *ast.DeferStmt:
				later[stmt.Call] = true
			}
			c, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			name := calleeName(c.Fun)
			last := name[strings.LastIndex(name, ".")+1:]
			if bindingMethods[last] {
				switch {
				case inLiteral:
					violations = append(violations, fmt.Sprintf(
						"line %d: %s() binds a port inside a function literal; bind it in main itself, before the first outgoing connection, and serve in the goroutine",
						fset.Position(c.Pos()).Line, name))
				case later[c]:
					violations = append(violations, fmt.Sprintf(
						"line %d: %s() binds a port in a go or defer statement, which runs it later; call it in main itself, before the first outgoing connection",
						fset.Position(c.Pos()).Line, name))
				}
				binds = append(binds, call{name, c.Pos()})
			}
			if startupDialers[name] {
				dials = append(dials, call{name, c.Pos()})
			}
			return true
		})
	}
	walk(mainFn.Body, false)

	if len(binds) == 0 {
		violations = append(violations, "main binds no port; every component listens on at least its metrics port")
	}
	if len(dials) == 0 {
		if !noStartupDial {
			violations = append(violations, "main opens no outgoing connection this guard knows; add the dialer it calls to startupDialers")
		}
		return violations
	}
	first := dials[0]
	for _, d := range dials[1:] {
		if d.pos < first.pos {
			first = d
		}
	}
	for _, b := range binds {
		if b.pos > first.pos {
			violations = append(violations, fmt.Sprintf(
				"line %d: %s() binds a port after %s() on line %d opened an outgoing connection, which can hold that port; bind every port before the first connection",
				fset.Position(b.pos).Line, b.name, first.name, fset.Position(first.pos).Line))
		}
	}
	return violations
}

// TestServersBindOnlyInAListenStep keeps every bind where main controls it.
// It reads the non-test Go files of every component folder and of pkg, and
// fails a call of ListenAndServe or ListenAndServeTLS, which bind when serving
// starts; a net.Listen outside pkg/portbind, the one place that binds; and a
// portbind call outside main.go and outside a function or method named
// Listen, so no constructor binds after main's first outgoing connection.
func TestServersBindOnlyInAListenStep(t *testing.T) {
	root := repoRootFromTest(t)
	mains, err := filepath.Glob(filepath.Join(root, "*", "main.go"))
	if err != nil {
		t.Fatalf("glob main.go: %v", err)
	}
	dirs := []string{filepath.Join(root, "pkg")}
	for _, m := range mains {
		dirs = append(dirs, filepath.Dir(m))
	}
	portbindDir := filepath.Join(root, "pkg", "portbind")
	fset := token.NewFileSet()
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" || d.Name() == "node_modules" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			isMain := path == filepath.Join(dir, "main.go")
			for _, msg := range bindSiteViolations(fset, f, isMain, filepath.Dir(path) == portbindDir) {
				t.Errorf("%s:%s", rel, msg)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
}

// bindSiteViolations describes each call in f that binds a port where
// TestServersBindOnlyInAListenStep does not allow it. isMain says f is a
// component's main.go, and inPortbind that f belongs to pkg/portbind.
func bindSiteViolations(fset *token.FileSet, f *ast.File, isMain, inPortbind bool) []string {
	var violations []string
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			name := calleeName(c.Fun)
			last := name[strings.LastIndex(name, ".")+1:]
			line := fset.Position(c.Pos()).Line
			switch {
			case last == "ListenAndServe" || last == "ListenAndServeTLS":
				violations = append(violations, fmt.Sprintf(
					"%d: %s() binds when serving starts; bind in a Listen step that main calls before its first outgoing connection, then Serve on that listener",
					line, name))
			case name == "net.Listen" && !inPortbind:
				violations = append(violations, fmt.Sprintf(
					"%d: net.Listen in %s; bind through pkg/portbind, the one place that binds", line, fn.Name.Name))
			case strings.HasPrefix(name, "portbind.") && !isMain && fn.Name.Name != "Listen":
				violations = append(violations, fmt.Sprintf(
					"%d: %s() in %s; bind only in main or in a function or method named Listen, which main calls before its first outgoing connection",
					line, name, fn.Name.Name))
			}
			return true
		})
	}
	return violations
}

// funcDecl returns the top-level function of f named name, or nil.
func funcDecl(f *ast.File, name string) *ast.FuncDecl {
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == name {
			return fn
		}
	}
	return nil
}

// calleeName names what a call calls: "pkg.Func" or "recv.Method" for a
// selector on an identifier, the method name alone for a longer selector
// chain, and the identifier for a plain function call.
func calleeName(fun ast.Expr) string {
	switch e := fun.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok {
			return id.Name + "." + e.Sel.Name
		}
		return e.Sel.Name
	default:
		return ""
	}
}
