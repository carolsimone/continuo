package run

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/spf13/cobra"
)

// stateListed is the state of a query list that is there.
const stateListed = "listed"

// whyNoList says for a person why an answer in each other state has no list.
var whyNoList = map[string]string{
	"not_ended":    "no queries yet: they are told when the attempt ends",
	"no_breakdown": "no breakdown: nobody told how the runtime's time splits up, so nothing is known of its queries",
	"lost":         "no query list: it did not reach continuo, for example because the worker restarted",
	"deleted":      "the query list was deleted: it was older than this install keeps query lists",
}

// queryEntry is one query of the list. Rows is nil when the warehouse reported
// none.
type queryEntry struct {
	Position              int64   `json:"position"`
	Kind                  string  `json:"kind"`
	Table                 string  `json:"table,omitempty"`
	SentAfterMilliseconds float64 `json:"sent_after_milliseconds"`
	Milliseconds          float64 `json:"milliseconds"`
	Rows                  *int64  `json:"rows,omitempty"`
	BeforeCodeStart       bool    `json:"before_code_start"`
	Failed                bool    `json:"failed"`
}

type queriesPayload struct {
	State      string             `json:"state"`
	Queries    []queryEntry       `json:"queries"`
	TotalCount int64              `json:"total_count"`
	Totals     []queryTotalsEntry `json:"totals"`
}

// NewQueriesCommand builds `continuo run queries <task-id> <attempt>`.
func NewQueriesCommand(factory RunClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "queries <task-id> <attempt>",
		Short: "List the queries one attempt sent its warehouse",
		Long: `List the queries one attempt sent its warehouse, or the slowest of them.

Use when the user asks which queries made a node slow, what its warehouse time went
into, what dbt itself asked the warehouse, or which query failed. "run attempts" gives
the task id, the number and the warehouse time of each attempt.

Arguments:
  <task-id>  The UUID of the task (the task_id of "run attempts" and "run graph").
  <attempt>  The number of the attempt, from 0 (the attempt of "run attempts").

Output (stdout, JSON):
  {"state":string,
   "queries":[{"position":number,"kind":string,"table":string,
               "sent_after_milliseconds":number,"milliseconds":number,"rows":number,
               "before_code_start":boolean,"failed":boolean}],
   "total_count":number,
   "totals":[{"kind":string,"count":number,"milliseconds":number,"rows":number}]}
  state says what became of the list, which is empty in every state but listed:
    listed        the list is there; it is empty when the attempt sent no query, or ended
                  before it told of one
    not_ended     the attempt goes on, and its queries are told with its end
    no_breakdown  nobody told how the time of the attempt's runtime splits up, so nothing
                  is known of its queries; also when the attempt never got to its runtime
    lost          the list did not reach continuo, for example because the worker
                  restarted, so only the totals are known
    deleted       the list was older than this install keeps query lists (90 days, unless
                  its admin set another number); the totals stay
  total_count counts the queries that ended, as the attempt's pod told them, and totals
  adds them up per kind. A query that still waited for its answer when dbt or the Python
  runtime exited counts as one that failed; with continuo-python-runtime 0.22.0 it is in
  neither. Nor are the last queries of a main container that was killed at once, such as
  for its memory. When total_count exceeds the length of "queries", the list holds the
  slowest ones, at most 300 of them.
  The list is in the order the queries were sent. position is a query's place among all
  the attempt's queries, from 1. kind is its first SQL keyword, such as SELECT, or OTHER.
  table is the table it is about, omitted when the node's runtime named none: dbt never
  names one, and Python only the table the node writes.
  sent_after_milliseconds is how long after the start of the main container it was sent,
  and milliseconds how long the attempt waited for its answer. rows is omitted when the
  warehouse reported none. before_code_start is true for a query sent before the node's
  code started, such as the ones dbt sends for itself. failed is true for one that failed,
  or still waited for its answer when the node's runtime exited.
  continuo never keeps the text of a query.

Errors:
  usage      (exit 2)  wrong number of arguments, a task id that is blank or not a UUID, or
                       an attempt that is not a whole number of 0 or more
  not_found  (exit 3)  there is no such attempt
  unavailable(exit 5)  run-controller is unreachable
  internal   (exit 6)  unexpected server error`,
		Example: "  continuo run queries 7c9e6679-7425-40de-944b-e07fc1f90ae7 0",
		Annotations: map[string]string{
			"output_schema": `{"state":"string","queries":[{"position":"number","kind":"string","table":"string","sent_after_milliseconds":"number","milliseconds":"number","rows":"number","before_code_start":"boolean","failed":"boolean"}],"total_count":"number","totals":[{"kind":"string","count":"number","milliseconds":"number","rows":"number"}]}`,
			"exit_codes":    `[0,2,3,5,6]`,
		},
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) != 2 {
				return usageFailure(cmd, stdout, stderr, "queries requires exactly two arguments: <task-id> <attempt>")
			}
			if strings.TrimSpace(args[0]) == "" {
				return usageFailure(cmd, stdout, stderr, "<task-id> must not be blank")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			attempt, err := parseAttemptNumber(args[1])
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.NewUsageError(err.Error()))
			}
			c, err := factory(cmd.Context(), cfg.RunControllerEndpoint)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			defer func() { _ = c.Close() }()

			ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
			defer cancel()
			resp, err := c.ListAttemptQueries(ctx, args[0], attempt)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}

			payload := toQueriesPayload(resp)
			if cfg.Human {
				return humanQueries(stderr, payload)
			}
			return output.EmitSuccess(stdout, payload)
		},
	}
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}

// parseAttemptNumber reads the <attempt> argument: a number of 0 or more that fits
// the request's int32.
func parseAttemptNumber(arg string) (int32, error) {
	n, err := strconv.ParseInt(arg, 10, 32)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("<attempt> must be a whole number of 0 or more, got %q", arg)
	}
	return int32(n), nil
}

// toQueriesPayload converts the response into the JSON payload; its lists are
// never nil, so they print as [] and not null.
func toQueriesPayload(resp *runv1.ListAttemptQueriesResponse) queriesPayload {
	p := queriesPayload{
		State:      resp.GetState(),
		Queries:    make([]queryEntry, 0, len(resp.GetQueries())),
		TotalCount: resp.GetTotalCount(),
		Totals:     toQueryTotals(resp.GetTotals()),
	}
	for _, q := range resp.GetQueries() {
		p.Queries = append(p.Queries, queryEntry{
			Position:              q.GetPosition(),
			Kind:                  q.GetKind(),
			Table:                 q.GetTable(),
			SentAfterMilliseconds: q.GetSentAfterMilliseconds(),
			Milliseconds:          q.GetMilliseconds(),
			Rows:                  q.Rows,
			BeforeCodeStart:       q.GetBeforeCodeStart(),
			Failed:                q.GetFailed(),
		})
	}
	return p
}

// humanQueries writes to w which queries p shows, or why it shows none, then one
// line per query, and the totals per kind.
func humanQueries(w io.Writer, p queriesPayload) error {
	lines := []string{p.shown()}
	for _, q := range p.Queries {
		lines = append(lines, "  "+q.line())
	}
	if len(p.Totals) > 0 {
		lines = append(lines, allQueries(p.Totals))
	}
	_, err := fmt.Fprintln(w, strings.Join(lines, "\n"))
	return err
}

// shown writes which of the attempt's queries p lists, or why it lists none.
func (p queriesPayload) shown() string {
	why, known := whyNoList[p.State]
	switch {
	case known:
		return why
	case p.State != stateListed:
		return "no query list: " + p.State
	case p.TotalCount == 0:
		return "no queries known: the attempt sent none, or ended before it told of one"
	case int64(len(p.Queries)) < p.TotalCount:
		return fmt.Sprintf("%d of %d queries shown: the slowest", len(p.Queries), p.TotalCount)
	default:
		return queryCount(p.TotalCount)
	}
}

// line writes q for a person.
func (q queryEntry) line() string {
	about := q.Kind
	if q.Table != "" {
		about += " " + q.Table
	}
	parts := []string{fmt.Sprintf("#%d", q.Position), about, "sent after " + queryTime(q.SentAfterMilliseconds), "took " + queryTime(q.Milliseconds)}
	if q.Rows != nil {
		parts = append(parts, fmt.Sprintf("%d rows", *q.Rows))
	}
	if q.BeforeCodeStart {
		parts = append(parts, "before the model started")
	}
	if q.Failed {
		parts = append(parts, "failed")
	}
	return strings.Join(parts, "  ")
}
