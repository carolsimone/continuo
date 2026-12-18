package streams_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// parseSample parses one Go source file for the listen-first guards.
func parseSample(t *testing.T, src string) (*token.FileSet, *ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "main.go", src, 0)
	if err != nil {
		t.Fatalf("parse sample: %v", err)
	}
	return fset, f
}

// mainViolations runs listenFirstViolations over the func main of src.
func mainViolations(t *testing.T, src string, noStartupDial bool) []string {
	t.Helper()
	fset, f := parseSample(t, src)
	return listenFirstViolations(fset, funcDecl(f, "main"), noStartupDial)
}

func TestListenFirstViolations_AMainThatBindsFirstPasses(t *testing.T) {
	got := mainViolations(t, `package main
func main() {
	metrics, _ := pkgmetrics.Listen(9464, reg, logger)
	lis, _ := portbind.Listen(50056, "gRPC")
	db, _ := pkgdb.Connect(ctx, cfg, pool, policy, logger)
	go func() { _ = srv.Serve(lis) }()
}`, false)
	if len(got) != 0 {
		t.Fatalf("want no violation, got %q", got)
	}
}

func TestListenFirstViolations_ABindAfterTheFirstDialFails(t *testing.T) {
	got := mainViolations(t, `package main
func main() {
	_, _ = pkgmetrics.Listen(9464, reg, logger)
	db, _ := pkgdb.Connect(ctx, cfg, pool, policy, logger)
	lis, _ := portbind.Listen(50056, "gRPC")
}`, false)
	if len(got) != 1 || !strings.Contains(got[0], "portbind.Listen() binds a port after pkgdb.Connect()") {
		t.Fatalf("want one late-bind violation naming both calls, got %q", got)
	}
}

func TestListenFirstViolations_ABindInsideAGoroutineFails(t *testing.T) {
	got := mainViolations(t, `package main
func main() {
	go func() { _ = srv.ListenAndServe() }()
	db, _ := pkgdb.Connect(ctx, cfg, pool, policy, logger)
}`, false)
	if len(got) != 1 || !strings.Contains(got[0], "srv.ListenAndServe() binds a port inside a function literal") {
		t.Fatalf("want one goroutine-bind violation, got %q", got)
	}
}

func TestListenFirstViolations_AMainWithNoKnownDialFailsUnlessExempt(t *testing.T) {
	src := `package main
func main() {
	_, _ = pkgmetrics.Listen(9464, reg, logger)
	conn := somewhere.Dial()
}`
	if got := mainViolations(t, src, false); len(got) != 1 || !strings.Contains(got[0], "add the dialer it calls to startupDialers") {
		t.Fatalf("want the unknown-dialer violation, got %q", got)
	}
	if got := mainViolations(t, src, true); len(got) != 0 {
		t.Fatalf("an exempt main wants no violation, got %q", got)
	}
}

func TestListenFirstViolations_AMainThatBindsNothingFails(t *testing.T) {
	got := mainViolations(t, `package main
func main() {
	db, _ := pkgdb.Connect(ctx, cfg, pool, policy, logger)
}`, false)
	if len(got) != 1 || !strings.Contains(got[0], "main binds no port") {
		t.Fatalf("want the no-bind violation, got %q", got)
	}
}

func TestBindSiteViolations(t *testing.T) {
	src := `package server
func NewServer(port int) *Server {
	lis, _ := portbind.Listen(port, "gRPC")
	return &Server{lis: lis}
}
func (s *Server) Listen() error {
	ln, err := portbind.ListenAddr(s.addr, "health")
	s.ln = ln
	return err
}
func (s *Server) Start() error { return s.srv.ListenAndServe() }
func raw() { _, _ = net.Listen("tcp", ":0") }`
	fset, f := parseSample(t, src)

	got := strings.Join(bindSiteViolations(fset, f, false, false), "\n")
	for _, want := range []string{
		"3: portbind.Listen() in NewServer",
		"11: ListenAndServe() binds when serving starts",
		"12: net.Listen in raw",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("want a violation %q, got:\n%s", want, got)
		}
	}
	if strings.Contains(got, "ListenAddr") {
		t.Errorf("a bind in a Listen method is allowed, got:\n%s", got)
	}

	inMain := strings.Join(bindSiteViolations(fset, f, true, false), "\n")
	if strings.Contains(inMain, "portbind.Listen() in NewServer") {
		t.Errorf("main.go may call portbind anywhere in its order, got:\n%s", inMain)
	}
	inPortbind := strings.Join(bindSiteViolations(fset, f, false, true), "\n")
	if strings.Contains(inPortbind, "net.Listen") {
		t.Errorf("pkg/portbind may call net.Listen, got:\n%s", inPortbind)
	}
}

func TestListenFirstViolations_AGoOrDeferStatementThatBindsFails(t *testing.T) {
	for _, stmt := range []string{"go healthServer.Listen()", "defer healthServer.Listen()"} {
		got := mainViolations(t, `package main
func main() {
	`+stmt+`
	db, _ := pkgdb.Connect(ctx, cfg, pool, policy, logger)
}`, false)
		if len(got) != 1 || !strings.Contains(got[0], "healthServer.Listen() binds a port in a go or defer statement") {
			t.Errorf("%s: want one go-or-defer violation, got %q", stmt, got)
		}
	}
}
