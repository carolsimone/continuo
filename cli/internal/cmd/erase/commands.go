package erase

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/spf13/cobra"
)

// commonLong is the part of every erase command's Long that says how the
// failed-log erasure runs, what it prints and how it fails.
const commonLong = `
Flags:
  --reason <text>  Why, such as the ticket of the request to erase a person's data. Required;
                   each component logs it with what it erased and the caller's
                   identity (CONTINUO_ACTOR, sent as x-continuo-user-id).
  --dry-run        Only print what each component would erase.

The command first asks every component for a dry run, in this order:
%s.
A component that refuses stops the command before anything is erased. Without
--dry-run it then sends the real calls in the same order and stops at the
first error: the components before it have erased their part (listed on
stderr), and running the same command again finishes the failed-log erasure, because a
second failed-log erasure of the same thing erases nothing more.
The customer's own bucket is never touched.

Output (stdout, JSON):
  {"dry_run":boolean,
   "components":[{"component":string,"failed_log_copies":number,
                  "failure_messages":number,"failure_lines":number}],
   "total":{"failed_log_copies":number,"failure_messages":number,"failure_lines":number}}
  One entry per component, in call order: what it erased, or with --dry-run
  what it would erase. Something already erased counts no more.

Errors (the message names the component):
  usage      (exit 2)  a missing or malformed argument, no --reason, or a request
                       the component refuses as malformed
  conflict   (exit 4)  %s
  unavailable(exit 5)  a component is unreachable or too slow
  internal   (exit 6)  a component failed; the same command may be run again`

// componentNames lists, comma separated, the components that serve target.
func componentNames(target client.FailedLogErasureTarget) string {
	names := make([]string, 0, len(components))
	for _, c := range componentsFor(target) {
		names = append(names, c.name)
	}
	return strings.Join(names, ", ")
}

// NewTenantCommand builds `continuo erase tenant <tenant-id>`.
func NewTenantCommand(cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	return newEraseCommand(spec{
		use:   "tenant <tenant-id>",
		short: "Erase every failed-log copy and failure text of a tenant",
		long: `Erase, for good, every failed-log copy of a tenant and the failure messages
and failure lines taken from them, for example when the tenant leaves.
execution-controller deletes the failed-log copies and result blocks and the
failure text of each attempt and release check leg; catalog removes the failure
line and log address of each failure precedent, which stays, marked erased,
with its error signature and its fix; release-controller removes the failure
text of each release check; agent-remediation the failure lines of each fix;
run-controller the failure message and log addresses of each attempt.

An admin command: it is not one for the chat.

Arguments:
  <tenant-id>  The tenant to erase. It must be the tenant the components serve
               (default on a single-tenant install), which confirms which
               tenant is meant.
` + fmt.Sprintf(commonLong, componentNames(client.EraseTenant),
			"a component refuses: execution-controller while a worker of the tenant\n                       is connected or an attempt of it has not ended, run-controller\n                       while a run of the tenant has not ended; the message names\n                       what still runs, and nothing was erased"),
		example: "  continuo erase tenant default --reason \"ticket 4711\" --dry-run\n  continuo erase tenant default --reason \"ticket 4711\"",
		target:  client.EraseTenant,
		parse: func(args []string) (client.FailedLogErasureRequest, string) {
			if len(args) != 1 || strings.TrimSpace(args[0]) == "" {
				return client.FailedLogErasureRequest{}, "erase tenant requires exactly one non-empty argument: <tenant-id>"
			}
			return client.FailedLogErasureRequest{TenantID: strings.TrimSpace(args[0])}, ""
		},
	}, cfg, stdout, stderr)
}

// NewAttemptsCommand builds `continuo erase attempts <task-id>/<attempt>...`.
func NewAttemptsCommand(cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	return newEraseCommand(spec{
		use:   "attempts <task-id>/<attempt>...",
		short: "Erase the failed-log copy and failure message of named attempts",
		long: `Erase, for good, the failed-log copy and failure message of each named
attempt, for a request to erase a person's data. execution-controller deletes the attempt's
failed-log copy and result block and the failure text of its deployment;
run-controller removes its failure message and the addresses of its log and
result block. An attempt has no failure line in catalog. An attempt a
component does not hold is skipped.

An admin command: it is not one for the chat.

Arguments:
  <task-id>/<attempt>  One or more attempts: the task id, a slash, and the
                       attempt number (0 for the task's first try), as
                       "run attempts" lists them. Split at the first slash.
` + fmt.Sprintf(commonLong, componentNames(client.EraseAttempts),
			"a component refuses because a named attempt has not ended; nothing\n                       was erased"),
		example: "  continuo erase attempts 6f1c0a52-8d1e-4b7a-9c3f-2a5d4e6b7c80/0 --reason \"ticket 4711\"\n  continuo erase attempts t-42/3 t-42/4 --reason \"ticket 4711\" --dry-run",
		target:  client.EraseAttempts,
		parse: func(args []string) (client.FailedLogErasureRequest, string) {
			if len(args) == 0 {
				return client.FailedLogErasureRequest{}, "erase attempts requires at least one <task-id>/<attempt>"
			}
			refs := make([]client.AttemptRef, 0, len(args))
			for _, a := range args {
				ref, msg := parseAttempt(a)
				if msg != "" {
					return client.FailedLogErasureRequest{}, msg
				}
				refs = append(refs, ref)
			}
			return client.FailedLogErasureRequest{Attempts: refs}, ""
		},
	}, cfg, stdout, stderr)
}

// NewPrecedentsCommand builds `continuo erase precedents <release-id>/<node-id>...`.
func NewPrecedentsCommand(cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	return newEraseCommand(spec{
		use:   "precedents <release-id>/<node-id>...",
		short: "Erase the failure text of named failure precedents",
		long: `Erase, for good, the failure text of each named failure precedent, for an
request to erase a person's data. execution-controller deletes the failed-log copies and result
blocks and the failure text of the node's release check leg Jobs in that
release; catalog removes the precedent's failure line and log address, and the
precedent stays, marked erased, with its error signature and its fix;
release-controller removes the node's failure text from the release's checks
and its fixes' checks; agent-remediation removes the node's failure line from
the release's fixes. A precedent a component holds nothing of is skipped.

An admin command: it is not one for the chat.

Arguments:
  <release-id>/<node-id>  One or more failure precedents: the rejected release,
                          a slash, and the node that failed in it, as
                          "precedents" lists them. Split at the first slash.
` + fmt.Sprintf(commonLong, componentNames(client.ErasePrecedents),
			"a component refuses the failed-log erasure; nothing was erased"),
		example: "  continuo erase precedents rel-a1b2c3d-201/finance.analytics.fct_orders --reason \"ticket 4711\"",
		target:  client.ErasePrecedents,
		parse: func(args []string) (client.FailedLogErasureRequest, string) {
			if len(args) == 0 {
				return client.FailedLogErasureRequest{}, "erase precedents requires at least one <release-id>/<node-id>"
			}
			refs := make([]client.PrecedentRef, 0, len(args))
			for _, a := range args {
				releaseID, nodeID, ok := splitRef(a)
				if !ok {
					return client.FailedLogErasureRequest{}, fmt.Sprintf("%q is not <release-id>/<node-id>", a)
				}
				refs = append(refs, client.PrecedentRef{ReleaseID: releaseID, NodeID: nodeID})
			}
			return client.FailedLogErasureRequest{Precedents: refs}, ""
		},
	}, cfg, stdout, stderr)
}

// parseAttempt parses "<task-id>/<attempt>", or returns the usage error's
// message. The attempt is a non-negative number that fits an int32, the type
// the request carries.
func parseAttempt(arg string) (client.AttemptRef, string) {
	taskID, number, ok := splitRef(arg)
	if !ok {
		return client.AttemptRef{}, fmt.Sprintf("%q is not <task-id>/<attempt>", arg)
	}
	attempt, err := strconv.ParseInt(number, 10, 32)
	if err != nil || attempt < 0 {
		return client.AttemptRef{}, fmt.Sprintf("%q: the attempt must be a whole number of 0 or more", arg)
	}
	return client.AttemptRef{TaskID: taskID, Attempt: int32(attempt)}, ""
}

// splitRef splits arg at its first slash into two non-empty, trimmed parts.
func splitRef(arg string) (string, string, bool) {
	left, right, found := strings.Cut(arg, "/")
	left, right = strings.TrimSpace(left), strings.TrimSpace(right)
	if !found || left == "" || right == "" {
		return "", "", false
	}
	return left, right, true
}
