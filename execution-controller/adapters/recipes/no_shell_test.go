package recipes

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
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

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// shellPrograms are the programs a container could run a command line
// through.
var shellPrograms = map[string]bool{
	"sh": true, "bash": true, "dash": true, "ash": true, "zsh": true, "ksh": true, "mksh": true, "busybox": true,
}

// runsAShell reports whether c names a shell program anywhere in its command:
// as the program it runs, or as the program another one starts (env,
// continuo-dbt's command after --).
func runsAShell(c recipe.Container) bool {
	for _, word := range c.Command {
		if shellPrograms[path.Base(word)] {
			return true
		}
	}
	return false
}

// carriesTheWarehouseLogin reports whether c names a role of a warehouse
// login: the project's own or its verify login.
func carriesTheWarehouseLogin(c recipe.Container) bool {
	return slices.ContainsFunc(c.Roles, func(r recipe.Role) bool {
		return r.Name == pkg_model.SecretRoleWarehouse || r.Name == pkg_model.SecretRoleWarehouseVerify
	})
}

// No container that carries the warehouse login runs a shell, in any recipe
// execution-controller writes: each runs one plain command, so what it runs is
// the command itself, never a command line a shell reads.
func TestNoContainerThatCarriesTheWarehouseLoginRunsAShell(t *testing.T) {
	checked := 0
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			if !carriesTheWarehouseLogin(c) {
				continue
			}
			checked++
			assert.False(t, runsAShell(c), "%s: container %s carries the warehouse login and runs a shell: %q",
				kind, c.Name, c.Command)
		}
	}
	require.NotZero(t, checked, "no container carries the warehouse login: the guard checks nothing")
}

// The guard sees a shell however a container names it.
func TestRunsAShell_SeesAShellAsTheCommandOrTheProgramAnotherStarts(t *testing.T) {
	for _, c := range []recipe.Container{
		{Command: []string{"sh", "-c", "dbt compile"}},
		{Command: []string{"/bin/bash", "-c", "dbt compile"}},
		{Command: []string{"env", "sh", "-c", "dbt compile"}},
		{Command: []string{"continuo-dbt", "--workdir=/work", "--", "/usr/bin/sh", "-c", "dbt seed"}},
	} {
		assert.True(t, runsAShell(c), "%q", c.Command)
	}
	for _, c := range []recipe.Container{
		{Command: []string{"dbt", "compile"}},
		{Command: []string{"continuo-dbt", "--workdir=/work", "--", "dbt", "seed", "--select", "shells"}},
		{},
	} {
		assert.False(t, runsAShell(c), "%q", c.Command)
	}
}

// The package's own code names no shell program, so a container it adds later
// cannot run one unnoticed, whichever recipe holds it.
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
