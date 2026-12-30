package run

import (
	"encoding/json"
	"os"
	"testing"

	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noteCase is one case of testdata/memory_notes.json: the attempts of a task and the note
// a person reads about them. The ui's tests read the same file, so the CLI and the ui say
// the same of the same task.
type noteCase struct {
	Case     string `json:"case"`
	Project  string `json:"project"`
	Attempts []struct {
		Status           string `json:"status"`
		FailureReason    string `json:"failure_reason"`
		Started          bool   `json:"started"`
		MemoryLimitBytes *int64 `json:"memory_limit_bytes"`
		MemoryPeakBytes  *int64 `json:"memory_peak_bytes"`
	} `json:"attempts"`
	Note string `json:"note"`
}

func noteCases(t *testing.T) []noteCase {
	t.Helper()
	raw, err := os.ReadFile("testdata/memory_notes.json")
	require.NoError(t, err)
	var cases []noteCase
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)
	return cases
}

// attemptsOf are the attempts of c as those of the task taskID.
func (c noteCase) attemptsOf(taskID string) []*runv1.TaskAttempt {
	var out []*runv1.TaskAttempt
	for i, a := range c.Attempts {
		attempt := &runv1.TaskAttempt{
			TaskId: taskID, ProjectName: c.Project, Attempt: int32(i), Status: a.Status, FailureReason: a.FailureReason,
			Telemetry: &runv1.AttemptTelemetry{MemoryLimitBytes: a.MemoryLimitBytes, MemoryPeakBytes: a.MemoryPeakBytes},
		}
		if a.Started {
			attempt.StartedAt = ts(2026, 12, 30, 9, i)
		}
		out = append(out, attempt)
	}
	return out
}

type notesOutput struct {
	Attempts []map[string]any    `json:"attempts"`
	Notes    []map[string]string `json:"memory_notes"`
}

// notesOf runs the command on a page of attempts, of a run that has beyond more, and
// returns what it prints.
func notesOf(t *testing.T, beyond int32, attempts []*runv1.TaskAttempt) notesOutput {
	t.Helper()
	total := beyond
	for range attempts {
		total++
	}
	fake := &fakeRunClient{attemptPgs: []*runv1.ListRunAttemptsResponse{{TotalCount: total, Attempts: attempts}}}
	stdout, _, exit := execute(t, NewAttemptsCommand, fake, testRunID)
	require.Equal(t, 0, exit, stdout)
	var out notesOutput
	require.NoError(t, json.Unmarshal([]byte(stdout), &out))
	return out
}

func TestRunAttempts_SaysWhatAMemoryKillLedTo(t *testing.T) {
	for _, tc := range noteCases(t) {
		t.Run(tc.Case, func(t *testing.T) {
			attempts := tc.attemptsOf(testTaskID)

			got := notesOf(t, 0, attempts)

			if tc.Note == "" {
				assert.Empty(t, got.Notes)
				return
			}
			assert.Equal(t, []map[string]string{{"task_id": testTaskID, "note": tc.Note}}, got.Notes)
		})
	}
}

// Each task has its own note, and a task with nothing to say has none. An attempt names its
// project.
func TestRunAttempts_KeepsTheNotesOfTasksApart(t *testing.T) {
	const quiet, killed, killedToo = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222", "33333333-3333-4333-8333-333333333333"
	atMaximum, retried := noteNamed(t, "the only try was killed at the maximum"), noteNamed(t, "the second try succeeded")
	attempts := append([]*runv1.TaskAttempt{{TaskId: quiet, ProjectName: "core", Status: "succeeded"}}, atMaximum.attemptsOf(killed)...)
	attempts = append(attempts, retried.attemptsOf(killedToo)...)

	got := notesOf(t, 0, attempts)

	assert.Equal(t, []map[string]string{{"task_id": killed, "note": atMaximum.Note}, {"task_id": killedToo, "note": retried.Note}}, got.Notes)
	require.Len(t, got.Attempts, 4)
	assert.Equal(t, "core", got.Attempts[0]["project_name"])
	assert.Equal(t, "ml", got.Attempts[1]["project_name"])
}

// A truncated page can end between two attempts of a task, so nothing is said of its last one.
func TestRunAttempts_SaysNothingOfATaskATruncatedPageMayCut(t *testing.T) {
	const whole, cut = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	killed := noteNamed(t, "every try was killed")

	got := notesOf(t, 1, append(killed.attemptsOf(whole), killed.attemptsOf(cut)...))

	assert.Equal(t, []map[string]string{{"task_id": whole, "note": killed.Note}}, got.Notes)
}

func TestRunAttempts_HumanModeWritesTheNoteUnderTheAttemptsOfItsTask(t *testing.T) {
	const killed, quiet = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	atMaximum := noteNamed(t, "the only try was killed at the maximum")
	attempts := append(atMaximum.attemptsOf(killed), &runv1.TaskAttempt{TaskId: quiet, Status: "dispatched"})
	for _, a := range attempts {
		a.Telemetry = nil
	}
	fake := &fakeRunClient{attemptPgs: []*runv1.ListRunAttemptsResponse{{TotalCount: 2, Attempts: attempts}}}

	_, stderr, exit := executeHuman(t, NewAttemptsCommand, fake, testRunID)

	require.Equal(t, 0, exit)
	assert.Equal(t, `2 of 2 attempts
  11111111-1111-4111-8111-111111111111  attempt 0  failed
  11111111-1111-4111-8111-111111111111  Killed at its memory limit, the maximum for project ml. An admin can raise it (worker.maxJobSize).
  22222222-2222-4222-8222-222222222222  attempt 0  dispatched
`, stderr)
}

// noteNamed is the case called name.
func noteNamed(t *testing.T, name string) noteCase {
	t.Helper()
	for _, c := range noteCases(t) {
		if c.Case == name {
			return c
		}
	}
	t.Fatalf("testdata/memory_notes.json has no case %q", name)
	return noteCase{}
}
