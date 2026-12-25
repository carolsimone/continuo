package streams_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// handlerDirs lists application-layer packages (relative to repo root) that
// must not import any adapters/* package, nor any gRPC/proto wire types. The
// dependency arrow runs adapter → port, never application → adapter. This covers
// request handlers as well as other application services — dispatchers,
// domain-service helpers, reconcile loops — that orchestrate via ports.
//
// Whole `service` subtrees are listed where the entire application layer is
// guarded (catalog); narrower entries are used where only specific
// application packages exist under a component's tree.
var handlerDirs = []string{
	"catalog/service",
	"run-controller/service/attemptreconcile",
	"run-controller/service/commands",
	"run-controller/service/cronloop",
	"run-controller/service/handlers",
	"run-controller/service/leasewaker",
	"run-controller/service/ports",
	"run-controller/service/querylistretention",
	"run-controller/service/runreads",
	"run-controller/service/runsettle",
	"run-controller/service/runstart",
	"run-controller/service/schedules",
	"run-controller/service/seedreconcile",
	"run-controller/service/topologyretention",
	"run-controller/service/failedlogerasure",
	"execution-controller/service/handlers",
	"execution-controller/service/deployer",
	"execution-controller/service/outcomes",
	"execution-controller/service/validation",
	"execution-controller/service/reports",
	"execution-controller/service/workerconn",
	"execution-controller/service/failedlogerasure",
	"release-controller/service/handlers",
	"agent-chat/service/chat",
	"agent-chat/service/retention",
	"remediation/service/handlers",
	"agent-remediation/service",
	"dead-letter-controller/service/handlers",
	"dead-letter-controller/service/trimmer",
	"egress-proxy/service",
	"worker/service",
	// Every component's Unit-of-Work port. The interface is application
	// vocabulary; the concrete *UnitOfWork that satisfies it belongs in
	// adapters/postgres, so this package must not reach back into an adapter.
	"execution-controller/service/uow",
	"catalog/service/uow",
	"release-controller/service/uow",
	"remediation/service/uow",
	"agent-remediation/service/uow",
	"run-controller/service/uow",
	"dead-letter-controller/service/uow",
}

// grpcEdgeDirs lists the gRPC edge packages (relative to repo root): handlers
// that parse a wire request and map the result to a wire response, so they
// import the component's generated proto and grpc status packages. They must
// still import no adapters/* package; they reach every collaborator through
// the read and application services behind ports.
var grpcEdgeDirs = []string{
	"run-controller/internal/grpc/runservice",
}

// forbiddenAppImports are import-path fragments the application layer must not
// reference directly: concrete adapters, and the gRPC/proto wire types that are
// an adapter concern. Application code reaches these only through ports.
var forbiddenAppImports = []struct {
	fragment string
	why      string
}{
	{"/adapters/", "declare the collaborator as a port (domain/repository or service/ports) and have the adapter implement it"},
	{"google.golang.org/grpc", "gRPC is an adapter concern — speak a domain-typed port and translate wire types in adapters/grpc"},
	{"/proto/", "generated proto wire types belong in adapters — define a domain-typed port and map them in the adapter"},
}

// TestServiceHandlersDoNotImportAdapters parses every .go file under each
// application-layer dir and asserts none imports an adapter package or a
// gRPC/proto wire-type package.
func TestServiceHandlersDoNotImportAdapters(t *testing.T) {
	root := repoRootFromTest(t)
	fset := token.NewFileSet()
	adaptersOnly := forbiddenAppImports[:1]
	type guarded struct {
		rel       string
		forbidden []struct{ fragment, why string }
	}
	var dirs []guarded
	for _, rel := range handlerDirs {
		dirs = append(dirs, guarded{rel, forbiddenAppImports})
	}
	for _, rel := range grpcEdgeDirs {
		dirs = append(dirs, guarded{rel, adaptersOnly})
	}
	for _, g := range dirs {
		rel := g.rel
		dir := filepath.Join(root, rel)
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			// Test files may import adapters/wire types to wire concrete
			// implementations for integration tests; only production code is guarded.
			if strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", path, err)
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				for _, bad := range g.forbidden {
					if strings.Contains(p, bad.fragment) {
						t.Errorf("%s: application code imports %q — %s", path, p, bad.why)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk dir %s: %v", dir, err)
		}
	}
}
