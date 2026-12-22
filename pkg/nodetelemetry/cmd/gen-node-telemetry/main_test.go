package main

import (
	_ "embed"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A list that holds every kind of entry once.
//
//go:embed testdata/small.yaml
var smallList string

// The Go file the small list gives, written by hand.
//
//go:embed testdata/small.golden.go.txt
var smallGolden string

func TestAListGivesItsGoNames(t *testing.T) {
	names := filepath.Join(t.TempDir(), "names.gen.go")

	require.NoError(t, run([]string{"testdata/small.yaml", names}))

	got, err := os.ReadFile(names) //nolint:gosec // G304: a file of the test's own folder
	require.NoError(t, err)
	assert.Equal(t, smallGolden, string(got))
}

// Zero is a value like any other. Only a rule with no value has no constant.
func TestAPortRuleWhoseValueIsZeroHasItsConstant(t *testing.T) {
	names := filepath.Join(t.TempDir(), "names.gen.go")

	require.NoError(t, run([]string{smallListWith(t, "value: 300", "value: 0"), names}))

	got, err := os.ReadFile(names) //nolint:gosec // G304: a file of the test's own folder
	require.NoError(t, err)
	require.Contains(t, smallGolden, "PortQueryLimit = 300\n")
	assert.Equal(t, strings.Replace(smallGolden, "PortQueryLimit = 300\n", "PortQueryLimit = 0\n", 1), string(got))
}

func TestTheCheckPassesOnTheNamesTheListGives(t *testing.T) {
	names := filepath.Join(t.TempDir(), "names.gen.go")
	require.NoError(t, run([]string{"testdata/small.yaml", names}))

	assert.NoError(t, run([]string{"-check", "testdata/small.yaml", names}))
}

// A changed meaning leaves every constant as it was, and the file is stale
// all the same: its comments come from the list too.
func TestTheCheckFailsOnStaleNames(t *testing.T) {
	for name, stale := range map[string]string{
		"a name the list does not have":   strings.Replace(smallGolden, `"dbt start"`, `"dbt begin"`, 1),
		"a meaning the list has reworded": strings.Replace(smallGolden, "dbt reads the project.", "dbt starts.", 1),
		"a constant added by hand":        smallGolden + "\nconst AttrMine = \"mine\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, smallGolden, stale)
			names := filepath.Join(t.TempDir(), "names.gen.go")
			require.NoError(t, os.WriteFile(names, []byte(stale), 0o600))

			err := run([]string{"-check", "testdata/small.yaml", names})

			require.ErrorContains(t, err, names+" is not what testdata/small.yaml gives")
			assert.ErrorContains(t, err, "run `go generate ./pkg/nodetelemetry/...` and commit the result")
			left, err := os.ReadFile(names) //nolint:gosec // G304: a file of the test's own folder
			require.NoError(t, err)
			assert.Equal(t, stale, string(left), "the check writes nothing")
		})
	}
}

func TestTheCheckFailsWithNoNames(t *testing.T) {
	names := filepath.Join(t.TempDir(), "names.gen.go")

	err := run([]string{"-check", "testdata/small.yaml", names})

	require.ErrorContains(t, err, names+" is not what testdata/small.yaml gives")
	assert.ErrorContains(t, err, "run `go generate ./pkg/nodetelemetry/...` and commit the result")
	assert.NoFileExists(t, names)
}

func TestTheCheckFailsOnNamesItCannotRead(t *testing.T) {
	folder := t.TempDir()

	assert.ErrorContains(t, run([]string{"-check", "testdata/small.yaml", folder}), folder+": is a directory")
}

// smallListWith writes the small list with old replaced by changed, once, and
// returns its path.
func smallListWith(t *testing.T, old, changed string) string {
	t.Helper()
	require.Contains(t, smallList, old)
	path := filepath.Join(t.TempDir(), "spans.yaml")
	require.NoError(t, os.WriteFile(path, []byte(strings.Replace(smallList, old, changed, 1)), 0o600))
	return path
}

// assertRefused checks that the command refuses the list and names every one
// of reasons, whether it is asked to write the names or to check them, and
// writes nothing.
func assertRefused(t *testing.T, list string, reasons ...string) {
	t.Helper()
	names := filepath.Join(t.TempDir(), "names.gen.go")
	for _, args := range [][]string{{list, names}, {"-check", list, names}} {
		err := run(args)
		require.Error(t, err)
		for _, reason := range reasons {
			assert.ErrorContains(t, err, reason)
		}
	}
	assert.NoFileExists(t, names)
}

func TestAListThatNamesTextIsRefused(t *testing.T) {
	for name, holds := range map[string]string{
		"db.query.text":            "the query's SQL text",
		"db.query.summary":         "a piece of the query's SQL text",
		"db.query.parameter.email": "a value of the query",
		"db.statement":             "the query's SQL text",
		"exception.message":        "a printed message",
		"exception.stacktrace":     "a printed message",
		"error.message":            "a printed message",
	} {
		t.Run(name, func(t *testing.T) {
			assertRefused(t, smallListWith(t, "k8s.pod.name", name),
				"attribute "+name+" holds "+holds+", and node telemetry never carries SQL text or a printed message")
		})
	}
	for kind, edit := range map[string][2]string{
		"span":      {"name: dbt start", "name: db.query.text"},
		"event":     {"events:\n  - name: continuo.query.totals", "events:\n  - name: db.query.text"},
		"metric":    {"name: container.cpu.time", "name: db.query.text"},
		"port rule": {"name: pod token", "name: db.query.text"},
	} {
		t.Run("as the name of a "+kind, func(t *testing.T) {
			assertRefused(t, smallListWith(t, edit[0], edit[1]), kind+" db.query.text holds the query's SQL text")
		})
	}
	t.Run("in the form of a span's name", func(t *testing.T) {
		assertRefused(t, smallListWith(t, "{db.operation.name} {db.collection.name}", "{db.query.summary}"),
			"span query: its form names db.query.summary, which is no attribute of the list")
	})
}

func TestAnEntryThatLeavesAFieldOutIsRefused(t *testing.T) {
	for reason, edit := range map[string][2]string{
		"span has no name":              {"- name: dbt start\n    to: [tenant]", "- to: [tenant]"},
		"span dbt start has no to":      {"name: dbt start\n    to: [tenant]", "name: dbt start"},
		"span dbt start has no starts":  {"    starts: the main container starts\n", ""},
		"span dbt start has no ends":    {"    ends: the node's code starts\n", ""},
		"span dbt start has no meaning": {"    meaning: dbt reads the project.\n", ""},
		"span dbt start has no missing": {"    missing: On a Python node.\n", ""},

		"event has no name":                          {"- name: continuo.query.totals\n    meaning", "- meaning"},
		"event continuo.query.totals has no meaning": {"    meaning: The queries of one kind so far.\n", ""},
		"event continuo.query.totals has no missing": {"kind so far.\n    missing: When the runtime sent none.\n", "kind so far.\n"},

		"attribute has no name":                    {"- name: continuo.run.id\n    to:", "- to:"},
		"attribute continuo.run.id has no to":      {"    to:\n      tenant: [every span]\n", ""},
		"attribute continuo.run.id has no type":    {"    type: string\n    meaning: The run.\n", "    meaning: The run.\n"},
		"attribute continuo.run.id has no meaning": {"    meaning: The run.\n", ""},
		"attribute continuo.run.id has no missing": {"The run.\n    missing: Never.\n", "The run.\n"},

		"metric has no name":                          {"- name: container.cpu.time\n    instrument", "- instrument"},
		"metric container.cpu.time has no instrument": {"    instrument: counter\n", ""},
		"metric container.cpu.time has no type":       {"counter\n    type: double\n", "counter\n"},
		"metric container.cpu.time has no unit":       {"    unit: s\n    meaning: The CPU time", "    meaning: The CPU time"},
		"metric container.cpu.time has no meaning":    {"    meaning: The CPU time so far.\n", ""},
		"metric container.cpu.time has no missing":    {"    missing: On cgroup v1.\n", ""},

		"port rule has no name":                 {"- name: pod token\n    meaning", "- meaning"},
		"port rule pod token has no meaning":    {"  - name: pod token\n    meaning: Each request carries it.\n", "  - name: pod token\n"},
		"port rule metrics path has no meaning": {"    meaning: Takes the metrics.\n", ""},
	} {
		t.Run(reason, func(t *testing.T) {
			assertRefused(t, smallListWith(t, edit[0], edit[1]), reason)
		})
	}
}

func TestEveryReasonAListIsRefusedForIsNamed(t *testing.T) {
	list := smallListWith(t, "- name: k8s.pod.name\n    to:\n      tenant: [dbt start]\n    type: string\n",
		"- name: db.query.text\n    to:\n      tenant: [dbt begin]\n")

	assertRefused(t, list,
		"attribute db.query.text has no type",
		"attribute db.query.text holds the query's SQL text",
		"attribute db.query.text goes to the tenant on dbt begin, which the tenant does not get")
}

func TestAFieldTheListDoesNotKnowIsRefused(t *testing.T) {
	assertRefused(t, smallListWith(t, "missing: On a Python node.", "absent: On a Python node."), "field absent not found")
}

// What follows a `---` is in the file, so a reader takes it for a part of the
// list.
func TestAListOfTwoDocumentsIsRefused(t *testing.T) {
	assertRefused(t, smallListWith(t, "port:\n", "---\nport:\n"), "more than one YAML document")
}

// An attribute goes to a receiver on a span or an event that receiver gets.
func TestAnAttributeOnASpanItsReceiverDoesNotGetIsRefused(t *testing.T) {
	for reason, edit := range map[string][2]string{
		"attribute k8s.pod.name goes to the tenant on dbt begin, which the tenant does not get":             {"tenant: [dbt start]", "tenant: [dbt begin]"},
		"attribute k8s.pod.name goes to the tenant on runtime, which the tenant does not get":               {"tenant: [dbt start]", "tenant: [runtime]"},
		"attribute k8s.pod.name goes to the tenant on continuo.query.totals, which the tenant does not get": {"tenant: [dbt start]", "tenant: [continuo.query.totals]"},
		"attribute continuo.warehouse.time goes to the worker on dbt start, which the worker does not get":  {"worker: [runtime]", "worker: [dbt start]"},
		"span dbt start goes to tenants, which is neither worker nor tenant":                                {"to: [tenant]", "to: [tenants]"},
	} {
		t.Run(reason, func(t *testing.T) {
			assertRefused(t, smallListWith(t, edit[0], edit[1]), reason)
		})
	}
}

func TestAnAttributeOfTheResourceIsAccepted(t *testing.T) {
	list := smallListWith(t, "tenant: [dbt start]", "tenant: [resource]")

	assert.NoError(t, run([]string{list, filepath.Join(t.TempDir(), "names.gen.go")}))
}
