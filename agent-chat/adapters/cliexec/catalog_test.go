package cliexec

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func loadCatalog(t *testing.T) *Catalog {
	raw, err := os.ReadFile("testdata/describe.json")
	require.NoError(t, err)
	c, err := NewCatalogFromDescribe(raw)
	require.NoError(t, err)
	return c
}

func TestCatalog_DerivesToolsFromDescribe(t *testing.T) {
	c := loadCatalog(t)

	status, ok := c.Lookup("schedule_status")
	require.True(t, ok)
	assert.Equal(t, []string{"schedule", "status"}, status.CLIPath)
	assert.False(t, status.Mutating)
	require.Len(t, status.Params, 1)
	assert.Equal(t, "schedule-name", status.Params[0].Name)
	assert.True(t, status.Params[0].Required)
	assert.NotEmpty(t, status.Description)

	run, ok := c.Lookup("schedule_run")
	require.True(t, ok)
	assert.True(t, run.Mutating)

	list, ok := c.Lookup("schedule_list")
	require.True(t, ok)
	assert.Empty(t, list.Params)
}

func TestCatalog_CancelIsTwoPositionalMutatingTool(t *testing.T) {
	c := loadCatalog(t)

	cancel, ok := c.Lookup("schedule_cancel")
	require.True(t, ok)
	assert.Equal(t, []string{"schedule", "cancel"}, cancel.CLIPath)
	assert.True(t, cancel.Mutating)
	require.Len(t, cancel.Params, 2)
	assert.Equal(t, "schedule-name", cancel.Params[0].Name)
	assert.True(t, cancel.Params[0].Required)
	assert.Equal(t, "reason", cancel.Params[1].Name)
	assert.True(t, cancel.Params[1].Required)
	assert.Equal(t, []string{"schedule-name", "reason"}, cancel.ParamOrder)
}

func TestCatalog_ExcludesDescribeItself(t *testing.T) {
	c := loadCatalog(t)
	_, ok := c.Lookup("describe")
	assert.False(t, ok)
}

// Failed-log erasure is an admin's command: describe marks its three commands
// as not for the chat, so no tool of the chat runs one.
func TestCatalog_ACommandNotForTheChatIsNoTool(t *testing.T) {
	c := loadCatalog(t)
	for _, name := range []string{"erase_tenant", "erase_attempts", "erase_precedents"} {
		_, ok := c.Lookup(name)
		assert.False(t, ok, "Lookup(%q)", name)
	}
	for _, tool := range c.Tools() {
		assert.NotEqual(t, "erase", tool.CLIPath[0], "tool %q is offered to the model", tool.Name)
	}
}

// One parameter name the model provider refuses makes it refuse every message,
// so the catalog refuses the command that has it, and names both.
func TestCatalog_RefusesAParameterNameTheModelProviderRefuses(t *testing.T) {
	for name, tc := range map[string]struct{ command, want string }{
		"an argument": {
			command: `{"path":"run stop","args":["<run-id>","<task-id>/<attempt>..."]}`,
			want:    `"<task-id>/<attempt>..."`,
		},
		"an argument over 64 characters": {
			command: `{"path":"run stop","args":["<` + strings.Repeat("a", 65) + `>"]}`,
			want:    strings.Repeat("a", 65),
		},
		"an argument with no name": {
			command: `{"path":"run stop","args":["<>"]}`,
			want:    `"<>"`,
		},
		"a chat flag": {
			command: `{"path":"run stop","args":[],"flags":[{"name":"why/how","chat":true}]}`,
			want:    `"--why/how"`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewCatalogFromDescribe([]byte(`{"commands":[` + tc.command + `]}`))
			require.Error(t, err)
			assert.Contains(t, err.Error(), `"run stop"`)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// A command that is not for the chat gives it no parameter, so its argument
// names are free.
func TestCatalog_TakesAnyArgumentNameOfACommandNotForTheChat(t *testing.T) {
	c, err := NewCatalogFromDescribe([]byte(`{"commands":[
		{"path":"erase attempts","args":["<task-id>/<attempt>..."],"not_for_chat":true},
		{"path":"run show","args":["<run-id>"]}]}`))
	require.NoError(t, err)
	require.Len(t, c.Tools(), 1)
	assert.Equal(t, "run_show", c.Tools()[0].Name)
}

func TestCatalog_UnknownToolDoesNotExist(t *testing.T) {
	c := loadCatalog(t)
	_, ok := c.Lookup("rm_rf")
	assert.False(t, ok)
}

// A bracketed positional in the CLI's Use string ("[source-run-id]") is
// offered to the chat as an optional parameter. This pins that node run's
// fourth positional is offered to the model as an optional parameter, ordered
// after the identity triple.
func TestCatalog_BracketedPositionalIsOptional(t *testing.T) {
	c := loadCatalog(t)

	nodeRun, ok := c.Lookup("node_run")
	require.True(t, ok)
	assert.Equal(t, []string{"node", "run"}, nodeRun.CLIPath)
	assert.True(t, nodeRun.Mutating)
	require.Len(t, nodeRun.Params, 4)
	for _, p := range nodeRun.Params[:3] {
		assert.True(t, p.Required, "identity triple param %q must be required", p.Name)
	}
	assert.Equal(t, "source-run-id", nodeRun.Params[3].Name)
	assert.False(t, nodeRun.Params[3].Required)
	assert.Equal(t, []string{"project", "schema", "table", "source-run-id"}, nodeRun.ParamOrder)
}

// The chat can only run node diff when the model can give both versions, so
// they are required parameters, in the order of the command.
func TestCatalog_NodeDiffTakesBothVersionsAsRequiredParameters(t *testing.T) {
	c := loadCatalog(t)

	diff, ok := c.Lookup("node_diff")
	require.True(t, ok)
	assert.Equal(t, []string{"node", "diff"}, diff.CLIPath)
	assert.False(t, diff.Mutating, "node_diff is a read")
	assert.Equal(t, []string{"project", "schema", "table", "from", "to"}, diff.ParamOrder)
	require.Len(t, diff.Params, 5)
	for _, p := range diff.Params {
		assert.True(t, p.Required, "param %q must be required", p.Name)
	}
}

// The dlq commands drive dead-letter-controller: redrive mutates and takes the
// ids plus an audit reason, while list's filters are optional bracketed
// positionals.
func TestCatalog_DLQTools(t *testing.T) {
	c := loadCatalog(t)

	redrive, ok := c.Lookup("dlq_redrive")
	require.True(t, ok)
	assert.Equal(t, []string{"dlq", "redrive"}, redrive.CLIPath)
	assert.True(t, redrive.Mutating)
	require.Len(t, redrive.Params, 2)
	assert.Equal(t, []string{"ids", "reason"}, redrive.ParamOrder)
	for _, p := range redrive.Params {
		assert.True(t, p.Required, "param %q must be required", p.Name)
	}

	list, ok := c.Lookup("dlq_list")
	require.True(t, ok)
	assert.False(t, list.Mutating)
	require.Len(t, list.Params, 2)
	for _, p := range list.Params {
		assert.False(t, p.Required, "param %q must be optional", p.Name)
	}
}

// The cron commands change a schedule, so the chat asks the operator before
// running one. set-cron's description is the one optional parameter; the others
// take only the schedule name.
func TestCatalog_CronToolsAreMutatingAndSetCronTakesAnOptionalDescription(t *testing.T) {
	c := loadCatalog(t)

	setCron, ok := c.Lookup("schedule_set-cron")
	require.True(t, ok)
	assert.Equal(t, []string{"schedule", "set-cron"}, setCron.CLIPath)
	assert.True(t, setCron.Mutating)
	assert.Equal(t, []string{"name", "cron", "timezone", "description"}, setCron.ParamOrder)
	require.Len(t, setCron.Params, 4)
	for _, p := range setCron.Params[:3] {
		assert.True(t, p.Required, "param %q must be required", p.Name)
	}
	assert.False(t, setCron.Params[3].Required, "description keeps the current one when omitted")

	for _, name := range []string{"schedule_remove-cron", "schedule_pause", "schedule_resume"} {
		tool, ok := c.Lookup(name)
		require.True(t, ok, name)
		assert.True(t, tool.Mutating, "%s changes a schedule", name)
		assert.Equal(t, []string{"name"}, tool.ParamOrder, name)
		require.Len(t, tool.Params, 1, name)
		assert.True(t, tool.Params[0].Required, name)
	}
}

// run rebase takes arguments that are partly required and partly optional: the
// run id and the release id the preview printed are required, and the
// changed-upstream choice is a bracketed positional the model may omit.
func TestCatalog_RunRebaseHasTwoRequiredAndOneOptionalPositional(t *testing.T) {
	c := loadCatalog(t)

	rebase, ok := c.Lookup("run_rebase")
	require.True(t, ok)
	assert.Equal(t, []string{"run", "rebase"}, rebase.CLIPath)
	require.Len(t, rebase.Params, 3)
	assert.Equal(t, []string{"run-id", "release-id", "with-changed-upstream"}, rebase.ParamOrder)
	assert.True(t, rebase.Params[0].Required)
	assert.True(t, rebase.Params[1].Required)
	assert.False(t, rebase.Params[2].Required)
}

// Every command that cancels a run or starts another one is mutating, so the
// chat asks the user to approve it before it runs; the reads of a run never
// are.
func TestCatalog_RunMutatingCommandsNeedApproval(t *testing.T) {
	c := loadCatalog(t)

	for _, name := range []string{"run_cancel", "run_rerun", "run_rebase"} {
		tool, ok := c.Lookup(name)
		require.True(t, ok, "tool %q must be in the catalog", name)
		assert.True(t, tool.Mutating, "tool %q must need approval", name)
	}
	for _, name := range []string{"run_show", "run_graph", "run_attempts", "run_rebase-preview", "schedule_runs"} {
		tool, ok := c.Lookup(name)
		require.True(t, ok, "tool %q must be in the catalog", name)
		assert.False(t, tool.Mutating, "tool %q is a read", name)
	}
}

// release notices and release warnings only read what release-controller stored, so
// the chat runs them without asking the user to approve them.
func TestCatalog_TheReleaseCommandsAreReadsWithOneRequiredPositional(t *testing.T) {
	c := loadCatalog(t)

	for _, name := range []string{"notices", "warnings"} {
		tool, ok := c.Lookup("release_" + name)
		require.True(t, ok, "tool release_%s must be in the catalog", name)
		assert.Equal(t, []string{"release", name}, tool.CLIPath)
		assert.Equal(t, []string{"release-id"}, tool.ParamOrder)
		assert.False(t, tool.Mutating, "release_%s is a read", name)
	}
}

// node full-refresh and its preview mark --acknowledge as a chat flag, so the
// chat can name the objects a seed's full refresh may drop: each tool offers it
// as an optional list parameter, after the positionals and outside their order.
// No other tool gains a flag parameter.
func TestCatalog_OnlyChatMarkedFlagsBecomeParameters(t *testing.T) {
	c := loadCatalog(t)

	acknowledges := map[string]bool{"node_full-refresh": true, "node_full-refresh-preview": false}
	for name, mutating := range acknowledges {
		tool, ok := c.Lookup(name)
		require.True(t, ok, name)
		assert.Equal(t, mutating, tool.Mutating, name)
		assert.Equal(t, []string{"project", "schema", "table", "source-run-id"}, tool.ParamOrder, name)
		require.Len(t, tool.Params, 5, name)
		ack := tool.Params[4]
		assert.Equal(t, "acknowledge", ack.Name, name)
		assert.True(t, ack.Flag, name)
		assert.True(t, ack.Repeated, name)
		assert.False(t, ack.Required, name)
		assert.Contains(t, ack.Description, "<schema>.<name>", "%s: the flag's usage describes the parameter", name)
	}

	for _, tool := range c.Tools() {
		for _, p := range tool.Params {
			if _, ok := acknowledges[tool.Name]; ok && p.Name == "acknowledge" {
				continue
			}
			assert.False(t, p.Flag, "tool %q must not offer flag %q to the chat", tool.Name, p.Name)
			assert.False(t, p.Repeated, "tool %q param %q is a single value", tool.Name, p.Name)
		}
	}
}
