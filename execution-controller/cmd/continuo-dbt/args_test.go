package main

import (
	"errors"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseArgs_ReadsEachOptionInBothForms(t *testing.T) {
	for _, argv := range [][]string{
		{"--workdir=/work", "--overlay=/shared/overlay", "--delete-list=/shared/del", "--", "dbt", "seed"},
		{"--workdir", "/work", "--overlay", "/shared/overlay", "--delete-list", "/shared/del", "--", "dbt", "seed"},
	} {
		got, err := parseArgs(argv)
		require.NoError(t, err, "%v", argv)
		assert.Equal(t, options{workdir: "/work", workdirSet: true, overlay: "/shared/overlay", deleteList: "/shared/del",
			command: []string{"dbt", "seed"}}, got, "%v", argv)
	}

	got, err := parseArgs([]string{"--workdir=/work", "--full-refresh=Analytics.Fx", "--project-dir=-dbt", "--", "dbt", "seed", "--select", "fx"})
	require.NoError(t, err)
	assert.Equal(t, options{workdir: "/work", workdirSet: true, fullRefresh: "Analytics.Fx", projectDir: "-dbt",
		command: []string{"dbt", "seed", "--select", "fx"}}, got, "a value that starts with - stays a value")
}

// The archive's options are read as every other option, and --workdir may be
// left out: the command then runs where the program starts.
func TestParseArgs_ReadsTheArchiveOptionsWithOrWithoutAWorkdir(t *testing.T) {
	got, err := parseArgs([]string{"--manifest=/t/manifest.json", "--compiled-code", "/t/compiled-code.tar", "--", "dbt", "compile"})
	require.NoError(t, err)
	assert.Equal(t, options{manifest: "/t/manifest.json", compiledCode: "/t/compiled-code.tar", command: []string{"dbt", "compile"}}, got)

	got, err = parseArgs([]string{"--workdir=/work", "--overlay=/o", "--manifest=/t/m.json", "--compiled-code=/t/c.tar", "--", "dbt", "compile"})
	require.NoError(t, err)
	assert.Equal(t, options{workdir: "/work", workdirSet: true, overlay: "/o", manifest: "/t/m.json", compiledCode: "/t/c.tar",
		command: []string{"dbt", "compile"}}, got)
}

// --workdir given with no value is a workdir that is not an absolute path,
// which runSteps refuses before it copies anything, not a missing option.
func TestParseArgs_AnEmptyWorkdirIsGiven(t *testing.T) {
	got, err := parseArgs([]string{"--workdir=", "--", "dbt"})
	require.NoError(t, err)
	assert.Equal(t, "", got.workdir)
	assert.True(t, got.workdirSet)
}

// In the --option value form, a word that looks like an option is not taken
// as the value: a known option, alone or with "=value", never is; otherwise
// "-" alone, a negative number and a word with a space are values.
func TestParseArgs_TheSeparateFormTakesNoValueThatLooksLikeAnOption(t *testing.T) {
	for _, value := range []string{"-x", "--overlay=/o", "--overlay=a b", "--project-dir", "--"} {
		_, err := parseArgs([]string{"--workdir", value, "--", "dbt"})
		var usage usageError
		assert.True(t, errors.As(err, &usage), "%q: %v", value, err)
	}
	for _, value := range []string{"-", "-1", "-0.5", "-.5", "-١٢", "-5\n", "-a b", "--unknown=a b"} {
		got, err := parseArgs([]string{"--workdir=/work", "--full-refresh", value, "--", "dbt"})
		require.NoError(t, err, "%q", value)
		assert.Equal(t, value, got.fullRefresh)
	}
}

// An option given twice keeps its last value, as the earlier program read it.
func TestParseArgs_TheLastOfAnOptionGivenTwiceWins(t *testing.T) {
	got, err := parseArgs([]string{"--workdir=/a", "--workdir", "/b", "--", "dbt"})
	require.NoError(t, err)
	assert.Equal(t, "/b", got.workdir)
}

func TestParseArgs_TheCommandKeepsEveryWordAfterTheFirstSeparator(t *testing.T) {
	got, err := parseArgs([]string{"--workdir=/work", "--", "dbt", "--full-refresh", "--", "x"})
	require.NoError(t, err)
	assert.Equal(t, []string{"dbt", "--full-refresh", "--", "x"}, got.command)
}

// An argument the program does not understand is a usage error: only a
// continuo that asks for a step this program does not know sends one.
func TestParseArgs_RefusesWhatItDoesNotUnderstand(t *testing.T) {
	for name, argv := range map[string][]string{
		"no separator":                         {"--workdir=/work", "dbt", "seed"},
		"no command":                           {"--workdir=/work", "--"},
		"unknown option":                       {"--workdir=/work", "--a-step-of-a-newer-continuo", "--", "dbt"},
		"option without its value":             {"--workdir=/work", "--full-refresh", "--", "dbt"},
		"an abbreviation of an option":         {"--workdir=/work", "--full=analytics.fx", "--", "dbt"},
		"an overlay without a workdir":         {"--overlay=/o", "--", "dbt"},
		"a full refresh without a workdir":     {"--full-refresh=analytics.fx", "--", "dbt"},
		"a seed load without a workdir":        {"--seed-load=trino", "--", "dbt"},
		"a manifest without an archive":        {"--manifest=/t/manifest.json", "--", "dbt"},
		"an archive without a manifest":        {"--compiled-code=/t/compiled-code.tar", "--", "dbt"},
		"a delete list without an overlay":     {"--workdir=/work", "--delete-list=/d", "--", "dbt"},
		"a project dir without a full refresh": {"--workdir=/work", "--project-dir=dbt", "--", "dbt"},
		"a word that is no option":             {"--workdir=/work", "stray", "--", "dbt"},
	} {
		_, err := parseArgs(argv)
		var usage usageError
		assert.True(t, errors.As(err, &usage), "%s: %v", name, err)
	}
}

// The worker reads the command continuo-dbt runs with recipe.WrappedCommand,
// to check it against the customer's policy file, and continuo-dbt finds its
// command the same way, so the two can never read different commands from one
// argument list.
func TestParseArgs_FindsTheCommandTheWorkerChecks(t *testing.T) {
	for _, argv := range [][]string{
		{"--", "dbt", "run"},
		{"--workdir=/work", "--", "dbt", "seed", "--select", "fx"},
		{"--workdir", "/work", "--full-refresh", "analytics.fx", "--", "dbt", "seed", "--select", "fx"},
		{"--workdir=/work", "--empty-seed=postgres", "--", "dbt", "seed", "--", "x"},
		{"--manifest=/t/m.json", "--compiled-code=/t/c.tar", "--", "dbt", "compile", "--profiles-dir", "/project"},
		{"--workdir=/work", "--overlay=/o", "--delete-list=/d", "--", "--", "dbt"},
	} {
		got, err := parseArgs(argv)
		require.NoError(t, err, "%v", argv)
		_, command, ok := recipe.WrappedCommand(argv)
		require.True(t, ok, "%v", argv)
		assert.Equal(t, got.command, command, "%v", argv)
	}

	// An argument list with no separator names no command, for either.
	_, err := parseArgs([]string{"--workdir=/work", "dbt", "run"})
	require.Error(t, err)
	_, _, ok := recipe.WrappedCommand([]string{"--workdir=/work", "dbt", "run"})
	assert.False(t, ok)
}
