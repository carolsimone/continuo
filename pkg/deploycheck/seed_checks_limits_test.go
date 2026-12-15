package deploycheck

import (
	"go/ast"
	"go/constant"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// The compile's compile-extras script (s3-sidecar/compile_extras.py) writes
// each seed's check file into one archive, which the worker hands over as one
// output and execution-controller stores member by member. A seed check file
// past what execution-controller stores of one member, or an archive past what
// the worker hands over of one output, would fail every compile of the
// project, so the script keeps a seed's file, or the archive, under those
// limits. Its two limits must follow the Go ones.
func TestTheSeedChecksArchiveFitsWhatTheWorkerAndExecutionControllerTake(t *testing.T) {
	root := repoRoot(t)
	script := readFile(t, filepath.Join(root, "s3-sidecar", "compile_extras.py"))

	fileMax := pythonConstant(t, script, "SEED_CHECK_FILE_MAX_BYTES")
	memberMax := goConstant(t, filepath.Join(root, "execution-controller", "adapters", "s3", "file_store.go"), "maxMemberBytes")
	if fileMax != memberMax {
		t.Errorf("compile_extras.py's SEED_CHECK_FILE_MAX_BYTES is %d, and execution-controller stores an archive member of at most %d bytes (maxMemberBytes): make them equal", fileMax, memberMax)
	}

	archiveMax := pythonConstant(t, script, "SEED_CHECKS_ARCHIVE_MAX_BYTES")
	if archiveMax > workerprotocol.MaxOutputBytes {
		t.Errorf("compile_extras.py's SEED_CHECKS_ARCHIVE_MAX_BYTES is %d, more than the %d bytes the worker hands over of one output (workerprotocol.MaxOutputBytes)", archiveMax, workerprotocol.MaxOutputBytes)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path) //nolint:gosec // G304: a path under the repository root
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// pythonConstant is the value of the module-level assignment NAME = <expr> in
// a Python file, where expr is an integer expression of whole numbers, <<, -,
// +, * and parentheses. Python orders << after - and +, and Go before them, so
// an expression that mixes << with another operator must put each shift in
// parentheses, which both read the same way.
func pythonConstant(t *testing.T, source, name string) int64 {
	t.Helper()
	m := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(name) + ` = ([0-9<>()+\-* ]+)$`).FindStringSubmatch(source)
	if m == nil {
		t.Fatalf("compile_extras.py assigns no %s an integer expression", name)
	}
	rest := regexp.MustCompile(`\(\s*\d+\s*<<\s*\d+\s*\)`).ReplaceAllString(m[1], "0")
	if strings.Contains(rest, "<<") && strings.ContainsAny(rest, "+-*") {
		t.Fatalf("compile_extras.py's %s = %s mixes << with another operator: put each shift in parentheses, since Python and Go order them differently", name, m[1])
	}
	return evalInt(t, name, m[1])
}

// goConstant is the value of the constant name declared in the Go file at path.
func goConstant(t *testing.T, path, name string) int64 {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			for i, ident := range vs.Names {
				if ident.Name == name && i < len(vs.Values) {
					return evalInt(t, name, types.ExprString(vs.Values[i]))
				}
			}
		}
	}
	t.Fatalf("%s declares no constant %s", path, name)
	return 0
}

func evalInt(t *testing.T, name, expr string) int64 {
	t.Helper()
	tv, err := types.Eval(token.NewFileSet(), nil, token.NoPos, expr)
	if err != nil || tv.Value == nil {
		t.Fatalf("%s = %s is no constant integer expression: %v", name, expr, err)
	}
	v, exact := constant.Int64Val(tv.Value)
	if !exact {
		t.Fatalf("%s = %s is no whole number", name, expr)
	}
	return v
}
