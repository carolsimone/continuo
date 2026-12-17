package streams_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// slogHandlerConstructors are the log/slog functions that build a handler from
// HandlerOptions.
var slogHandlerConstructors = map[string]bool{
	"NewJSONHandler": true,
	"NewTextHandler": true,
}

// recordOption names the option the handler of the worker's local record is
// passed to, and recordMain the component whose main.go must pass one. The
// worker writes the record at Info whatever LOG_LEVEL says
// (docs/arch/components/worker.md, "The local record"), so the handler built
// inside that option's call keeps a level of its own.
const (
	recordOption = "WithRecord"
	recordMain   = "worker"
)

// TestComponentMainsLogAtTheConfiguredLevel discovers every component's main.go
// one level under the repo root and fails when one builds a log/slog handler
// whose HandlerOptions.Level is not a pkgconfig.LoadLogLevel(...) call, or
// builds no handler at all. LOG_LEVEL reaches every pod from the chart's
// global.logLevel; a main that fixes its own level, or passes no options,
// logs at that level whatever the install asked for. The one handler exempt
// is the worker's local record's, built in worker/main.go inside the call of
// recordOption, which must name slog.LevelInfo and must be there.
func TestComponentMainsLogAtTheConfiguredLevel(t *testing.T) {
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
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		record := map[*ast.CallExpr]bool{}
		if filepath.Base(filepath.Dir(path)) == recordMain {
			record = recordHandlers(f)
			if len(record) == 0 {
				t.Errorf("%s passes no slog handler to %s, so the local record follows LOG_LEVEL", path, recordOption)
			}
		}
		handlers := 0
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !isSlogHandler(call) {
				return true
			}
			sel := call.Fun.(*ast.SelectorExpr)
			if record[call] {
				if len(call.Args) != 2 || !levelIsInfo(call.Args[1]) {
					t.Errorf("%s:%d: the local record's slog.%s must be built with HandlerOptions{Level: slog.LevelInfo}, so LOG_LEVEL drops none of its lines",
						path, fset.Position(call.Pos()).Line, sel.Sel.Name)
				}
				return true
			}
			handlers++
			if len(call.Args) != 2 || !levelIsLoadLogLevel(call.Args[1]) {
				t.Errorf("%s:%d: slog.%s is built without HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}, so the component ignores LOG_LEVEL",
					path, fset.Position(call.Pos()).Line, sel.Sel.Name)
			}
			return true
		})
		if handlers == 0 {
			t.Errorf("%s builds no slog handler; build the component logger in main with HandlerOptions{Level: pkgconfig.LoadLogLevel(v)}", path)
		}
	}
}

// isSlogHandler reports whether call builds a log/slog handler from
// HandlerOptions.
func isSlogHandler(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !slogHandlerConstructors[sel.Sel.Name] {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "slog"
}

// recordHandlers returns the slog handler calls of f built inside a call of
// recordOption: the handlers of the worker's local record.
func recordHandlers(f *ast.File) map[*ast.CallExpr]bool {
	out := map[*ast.CallExpr]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != recordOption {
			return true
		}
		for _, arg := range call.Args {
			ast.Inspect(arg, func(n ast.Node) bool {
				if inner, ok := n.(*ast.CallExpr); ok && isSlogHandler(inner) {
					out[inner] = true
				}
				return true
			})
		}
		return true
	})
	return out
}

// levelField returns the Level field of opts, a &slog.HandlerOptions{...}
// literal, or nil when it sets none.
func levelField(opts ast.Expr) ast.Expr {
	if u, ok := opts.(*ast.UnaryExpr); ok && u.Op == token.AND {
		opts = u.X
	}
	lit, ok := opts.(*ast.CompositeLit)
	if !ok {
		return nil
	}
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Level" {
			return kv.Value
		}
	}
	return nil
}

// levelIsLoadLogLevel reports whether opts is a &slog.HandlerOptions{...}
// literal whose Level field is a call to LoadLogLevel.
func levelIsLoadLogLevel(opts ast.Expr) bool {
	call, ok := levelField(opts).(*ast.CallExpr)
	if !ok {
		return false
	}
	fn, ok := call.Fun.(*ast.SelectorExpr)
	return ok && fn.Sel.Name == "LoadLogLevel"
}

// levelIsInfo reports whether opts is a &slog.HandlerOptions{...} literal
// whose Level field is slog.LevelInfo.
func levelIsInfo(opts ast.Expr) bool {
	sel, ok := levelField(opts).(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "LevelInfo" {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "slog"
}

// TestChartLogLevelsMatchTheComponents pins the level list the chart's
// continuo.logLevel helper (the library chart continuo-lib's
// deploy/continuo/charts/continuo-lib/templates/_common.tpl, which both charts
// render) accepts to
// the LOG_LEVEL names the components accept. A name the chart rendered and the
// components refused would stop every component at startup; one the components
// accept and the chart refuses could not be installed.
func TestChartLogLevelsMatchTheComponents(t *testing.T) {
	path := filepath.Join(repoRootFromTest(t), "deploy", "continuo", "charts", "continuo-lib", "templates", "_common.tpl")
	src, err := os.ReadFile(path) //nolint:gosec // G304: path is built from the repo root and fixed segments
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	list := regexp.MustCompile(`(?s)define "continuo\.logLevel".*?\$accepted := list ([^\n]+?) -\}\}`).FindSubmatch(src)
	if list == nil {
		t.Fatalf("%s declares no continuo.logLevel helper with an $accepted list", path)
	}
	var got []string
	for _, m := range regexp.MustCompile(`"([a-z]+)"`).FindAllSubmatch(list[1], -1) {
		got = append(got, string(m[1]))
	}
	if want := pkgconfig.AcceptedLogLevels(); !slices.Equal(got, want) {
		t.Fatalf("continuo.logLevel accepts %v, want %v (pkg/config.AcceptedLogLevels, in order)", got, want)
	}
}

// TestTopologyControllerLogLevelsMatchTheGoComponents pins the LOG_LEVEL names
// topology-controller accepts (_LOG_LEVELS in its config module) to
// pkgconfig.AcceptedLogLevels, so one install-wide value is honoured by every
// component or refused by every one.
func TestTopologyControllerLogLevelsMatchTheGoComponents(t *testing.T) {
	path := filepath.Join(repoRootFromTest(t), "topology-controller", "config", "config.py")
	src, err := os.ReadFile(path) //nolint:gosec // G304: path is built from the repo root and fixed segments
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	block := regexp.MustCompile(`(?s)_LOG_LEVELS = \{(.*?)\n\}`).FindSubmatch(src)
	if block == nil {
		t.Fatalf("%s declares no _LOG_LEVELS mapping", path)
	}
	var got []string
	for _, m := range regexp.MustCompile(`"([a-z]+)":`).FindAllSubmatch(block[1], -1) {
		got = append(got, string(m[1]))
	}
	if want := pkgconfig.AcceptedLogLevels(); !slices.Equal(got, want) {
		t.Fatalf("topology-controller _LOG_LEVELS names %v, want %v (pkg/config.AcceptedLogLevels, in order)", got, want)
	}
}
