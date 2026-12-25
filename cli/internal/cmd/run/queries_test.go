package run

import (
	"encoding/json"
	"testing"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// attemptWith is a server whose task testTaskID has one attempt, attempt, with list
// as its query list.
func attemptWith(attempt int32, list *runv1.ListAttemptQueriesResponse) *fakeRunClient {
	return &fakeRunClient{queryLists: map[attemptOfTask]*runv1.ListAttemptQueriesResponse{{testTaskID, attempt}: list}}
}

// queriesFake lists 2 of the 312 queries attempt 2 sent.
func queriesFake() *fakeRunClient {
	return attemptWith(2, &runv1.ListAttemptQueriesResponse{
		State: "listed", TotalCount: 312,
		Queries: []*runv1.ListedQuery{
			{Position: 1, Kind: "SELECT", Table: "information_schema.tables", SentAfterMilliseconds: 5500, Milliseconds: 250.512, Rows: new(int64(14)), BeforeCodeStart: true},
			{Position: 307, Kind: "CREATE", SentAfterMilliseconds: 9125, Milliseconds: 0.4, Failed: true},
		},
		Totals: []*runv1.QueryTotals{
			{Kind: "SELECT", Count: 311, Milliseconds: 32300.512, Rows: new(int64(14))},
			{Kind: "CREATE", Count: 1, Milliseconds: 0.4},
		},
	})
}

// A query the warehouse reported no rows for prints none, and one that names no
// table prints no table.
func TestRunQueries_PrintsTheListAndTheTotalsOfEveryQuery(t *testing.T) {
	fake := queriesFake()

	stdout, stderr, exit := execute(t, NewQueriesCommand, fake, testTaskID, "2")

	require.Equal(t, 0, exit, stdout)
	assert.Empty(t, stderr)
	assert.JSONEq(t, `{"state":"listed","queries":[
			{"position":1,"kind":"SELECT","table":"information_schema.tables","sent_after_milliseconds":5500,"milliseconds":250.512,"rows":14,"before_code_start":true,"failed":false},
			{"position":307,"kind":"CREATE","sent_after_milliseconds":9125,"milliseconds":0.4,"before_code_start":false,"failed":true}],
		"total_count":312,
		"totals":[{"kind":"SELECT","count":311,"milliseconds":32300.512,"rows":14},{"kind":"CREATE","count":1,"milliseconds":0.4}]}`, stdout)
	assert.Equal(t, []bool{true}, fake.deadlineCalls, "the call ends with --timeout")
}

func TestRunQueries_HumanModeSaysWhichQueriesItShows(t *testing.T) {
	stdout, stderr, exit := executeHuman(t, NewQueriesCommand, queriesFake(), testTaskID, "2")

	require.Equal(t, 0, exit)
	assert.Empty(t, stdout)
	assert.Equal(t, `2 of 312 queries shown: the slowest
  #1  SELECT information_schema.tables  sent after 5.5s  took 251ms  14 rows  before the model started
  #307  CREATE  sent after 9.125s  took 400µs  failed
312 queries: 311 SELECT in 32.301s, 1 CREATE in 400µs
`, stderr)
}

// Without a list the answer says why, with the totals that are known. A list with
// no query says only that none was told: the attempt can have ended before it told
// of one.
func TestRunQueries_HumanModeSaysWhyThereIsNoList(t *testing.T) {
	totals := []*runv1.QueryTotals{{Kind: "SELECT", Count: 2, Milliseconds: 300}}
	for state, tc := range map[string]struct {
		answer *runv1.ListAttemptQueriesResponse
		want   string
	}{
		"every query is shown": {
			&runv1.ListAttemptQueriesResponse{
				State: "listed", TotalCount: 1, Totals: []*runv1.QueryTotals{{Kind: "SELECT", Count: 1, Milliseconds: 300}},
				Queries: []*runv1.ListedQuery{{Position: 1, Kind: "SELECT", Milliseconds: 300}},
			},
			"1 query\n  #1  SELECT  sent after 0s  took 300ms\n1 query: 1 SELECT in 300ms\n",
		},
		"no query was told": {
			&runv1.ListAttemptQueriesResponse{State: "listed"},
			"no queries known: the attempt sent none, or ended before it told of one\n",
		},
		"the attempt goes on": {
			&runv1.ListAttemptQueriesResponse{State: "not_ended"},
			"no queries yet: they are told when the attempt ends\n",
		},
		"no breakdown": {
			&runv1.ListAttemptQueriesResponse{State: "no_breakdown"},
			"no breakdown: nobody told how the runtime's time splits up, so nothing is known of its queries\n",
		},
		"the list was deleted": {
			&runv1.ListAttemptQueriesResponse{State: "deleted", TotalCount: 2, Totals: totals},
			"the query list was deleted: it was older than this install keeps query lists\n2 queries: 2 SELECT in 300ms\n",
		},
		"no report brought the list": {
			&runv1.ListAttemptQueriesResponse{State: "lost", TotalCount: 2, Totals: totals},
			"no query list: it did not reach continuo, for example because the worker restarted\n2 queries: 2 SELECT in 300ms\n",
		},
		"a state this CLI does not know": {
			&runv1.ListAttemptQueriesResponse{State: "archived", TotalCount: 2, Totals: totals},
			"no query list: archived\n2 queries: 2 SELECT in 300ms\n",
		},
	} {
		t.Run(state, func(t *testing.T) {
			_, stderr, exit := executeHuman(t, NewQueriesCommand, attemptWith(0, tc.answer), testTaskID, "0")

			require.Equal(t, 0, exit)
			assert.Equal(t, tc.want, stderr)
		})
	}
}

func TestRunQueries_AnAttemptWithNoListPrintsEmptyListsNotNull(t *testing.T) {
	stdout, _, exit := execute(t, NewQueriesCommand, attemptWith(0, &runv1.ListAttemptQueriesResponse{State: "no_breakdown"}), testTaskID, "0")

	require.Equal(t, 0, exit)
	assert.JSONEq(t, `{"state":"no_breakdown","queries":[],"total_count":0,"totals":[]}`, stdout)
}

func TestRunQueries_AnUnknownAttemptExits3(t *testing.T) {
	stdout, _, exit := execute(t, NewQueriesCommand, queriesFake(), testTaskID, "7")

	assert.Equal(t, 3, exit)
	var env map[string]output.CLIError
	require.NoError(t, json.Unmarshal([]byte(stdout), &env))
	assert.Equal(t, output.CodeNotFound, env["error"].Code)
	assert.Equal(t, "attempt 7 of task "+testTaskID+" not found", env["error"].Message)
}

func TestRunQueries_OutputMatchesItsSchema(t *testing.T) {
	stdout, _, exit := execute(t, NewQueriesCommand, queriesFake(), testTaskID, "2")
	require.Equal(t, 0, exit)

	cmd := NewQueriesCommand(nil, &config.Config{}, nil, nil)
	requireShapeMatches(t, json.RawMessage(cmd.Annotations["output_schema"]), json.RawMessage(stdout))
}

// The attempt is a whole number of 0 or more that the request can carry.
func TestRunQueries_RefusedArgumentsExit2(t *testing.T) {
	for name, args := range map[string][]string{
		"no arguments":      {},
		"no attempt":        {testTaskID},
		"too many":          {testTaskID, "0", "1"},
		"a blank task id":   {" ", "0"},
		"no number":         {testTaskID, "latest"},
		"below 0":           {"--", testTaskID, "-1"},
		"not whole":         {testTaskID, "1.5"},
		"above a request's": {testTaskID, "2147483648"},
	} {
		t.Run(name, func(t *testing.T) {
			stdout, _, exit := execute(t, NewQueriesCommand, queriesFake(), args...)

			assert.Equal(t, 2, exit)
			var env map[string]output.CLIError
			require.NoError(t, json.Unmarshal([]byte(stdout), &env))
			assert.Equal(t, output.CodeUsage, env["error"].Code)
		})
	}
}
