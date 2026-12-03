package k8s

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// shellPrograms are the programs a container could run a command line
// through.
var shellPrograms = map[string]bool{
	"sh": true, "bash": true, "dash": true, "ash": true, "zsh": true, "ksh": true, "mksh": true, "busybox": true,
}

// runsAShell reports whether c names a shell program anywhere in its command
// or arguments: as its command, or as the program another one starts (env,
// continuo-dbt's command after --).
func runsAShell(c corev1.Container) bool {
	for _, word := range slices.Concat(c.Command, c.Args) {
		if shellPrograms[path.Base(word)] {
			return true
		}
	}
	return false
}

// carriesTheWarehouseLogin reports whether c reads the warehouse Secret
// (jobPodSpecKinds names it warehouse-conn).
func carriesTheWarehouseLogin(c corev1.Container) bool {
	for _, from := range c.EnvFrom {
		if from.SecretRef != nil && from.SecretRef.Name == "warehouse-conn" {
			return true
		}
	}
	return false
}

// No container that carries the warehouse login runs a shell, in any Job
// execution-controller builds: each runs one plain command, so what it runs is
// the command itself, never a command line a shell reads.
func TestNoContainerThatCarriesTheWarehouseLoginRunsAShell(t *testing.T) {
	checked := 0
	for kind, spec := range jobPodSpecKinds(t) {
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			if !carriesTheWarehouseLogin(c) {
				continue
			}
			checked++
			assert.False(t, runsAShell(c), "%s: container %s carries the warehouse login and runs a shell: %q %q",
				kind, c.Name, c.Command, c.Args)
		}
	}
	require.NotZero(t, checked, "no container carries the warehouse login: the guard checks nothing")
}

// The guard sees a shell however a container names it.
func TestRunsAShell_SeesAShellAsTheCommandOrTheProgramAnotherStarts(t *testing.T) {
	for _, c := range []corev1.Container{
		{Command: []string{"sh", "-c", "dbt compile"}},
		{Command: []string{"/bin/bash", "-c", "dbt compile"}},
		{Command: []string{"env", "sh", "-c", "dbt compile"}},
		{Command: []string{"continuo-dbt", "--workdir=/work", "--"}, Args: []string{"/usr/bin/sh", "-c", "dbt seed"}},
	} {
		assert.True(t, runsAShell(c), "%q %q", c.Command, c.Args)
	}
	for _, c := range []corev1.Container{
		{Command: []string{"dbt", "compile"}},
		{Command: []string{"continuo-dbt", "--workdir=/work", "--", "dbt", "seed", "--select", "shells"}},
		{},
	} {
		assert.False(t, runsAShell(c), "%q %q", c.Command, c.Args)
	}
}

// The adapter's own code names no shell program, so a container it adds later
// cannot run one unnoticed, whichever Job builds it.
func TestTheAdapterNamesNoShellProgram(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	parsed := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name) //nolint:gosec // G304: a Go file of this package, listed by the glob above
		require.NoError(t, err)
		f, err := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, err, name)
		parsed++
		ast.Inspect(f, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			value, err := strconv.Unquote(lit.Value)
			if err != nil {
				return true
			}
			assert.False(t, shellPrograms[path.Base(value)], "%s names the shell program %q", fset.Position(lit.Pos()), value)
			return true
		})
	}
	require.NotZero(t, parsed)
}

// seedLoadParams is the Job of a production load of the fx seed whose
// dependents check runs in mode.
func seedLoadParams(mode seedreload.DependentsCheckMode) JobParams {
	p := seedJobParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: mode, Family: warehouse.SchemaBound,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}}
	return p
}
