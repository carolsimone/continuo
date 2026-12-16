package repositorytest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	repository "github.com/carolsimone/continuo/run-controller/domain/repository"
)

// Text is the failure text of an attempt: its failure message and the
// addresses of its log and its result block. An empty string is a part the
// attempt does not hold.
type Text struct {
	Message, LogKey, RunResultsURI string
}

// PlantedAttempt is an attempt for a FailureTextStore to hold as given.
type PlantedAttempt struct {
	Ref    failuretext.AttemptRef
	Status run.AttemptStatus
	Text   Text
}

// FailureTextStore is a repository.FailureTextRepository the suite can fill
// with runs and attempts and read back. A store holds nothing of the tenants
// the suite makes up and has a transaction open, so its writes work;
// whatever the suite plants is gone when its test ends.
type FailureTextStore interface {
	repository.FailureTextRepository
	// PlantRun stores a run of the tenant in status, created at createdAt,
	// and returns its id.
	PlantRun(t *testing.T, tenantID string, status run.RunStatus, createdAt time.Time) uuid.UUID
	// PlantAttempt stores a, an attempt of the tenant's run runID; its task
	// is created when the store has none of that id.
	PlantAttempt(t *testing.T, tenantID string, runID uuid.UUID, a PlantedAttempt)
	// TextOf returns the failure text of the tenant's attempt ref and whether
	// the store holds the attempt.
	TextOf(t *testing.T, tenantID string, ref failuretext.AttemptRef) (Text, bool)
}

// RunFailureTextContract holds the implementation newStore builds to the
// behaviour every repository.FailureTextRepository shares. Each test gets a
// store and tenants of its own from newStore.
func RunFailureTextContract(t *testing.T, newStore func(t *testing.T) FailureTextStore) {
	t.Helper()
	ctx := context.Background()
	tenant := func() string { return "contract-" + uuid.NewString() }
	full := Text{Message: "duplicate key for bob@example.com", LogKey: "logs/t/0.log", RunResultsURI: "s3://results/t/0.json"}
	ref := func(n int32) failuretext.AttemptRef { return failuretext.AttemptRef{TaskID: uuid.New(), Attempt: n} }
	at := func(minute int) time.Time { return time.Date(2026, 1, 1, 0, minute, 0, 0, time.UTC) }
	textOf := func(t *testing.T, store FailureTextStore, tenantID string, r failuretext.AttemptRef) Text {
		t.Helper()
		got, ok := store.TextOf(t, tenantID, r)
		require.True(t, ok, "the store holds attempt %s", r)
		return got
	}

	t.Run("the runs that have not ended are listed oldest first, up to the limit, of the tenant alone", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		cancelling := store.PlantRun(t, mine, run.RunStatusCancelling, at(3))
		pending := store.PlantRun(t, mine, run.RunStatusPending, at(1))
		running := store.PlantRun(t, mine, run.RunStatusRunning, at(2))
		for _, s := range run.TerminalRunStatuses() {
			store.PlantRun(t, mine, s, at(0))
		}
		store.PlantRun(t, theirs, run.RunStatusRunning, at(0))

		all, err := store.UnendedRuns(ctx, mine, 10)
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{pending, running, cancelling}, all)

		two, err := store.UnendedRuns(ctx, mine, 2)
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{pending, running}, two)

		none, err := store.UnendedRuns(ctx, tenant(), 10)
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("a tenant's attempts lose their failure text batch by batch, and another tenant's keep theirs", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		runID, otherRun := store.PlantRun(t, mine, run.RunStatusFailed, at(0)), store.PlantRun(t, theirs, run.RunStatusFailed, at(0))
		message, logOnly, resultsOnly, clean := ref(0), ref(1), ref(0), ref(0)
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: message, Status: run.AttemptFailed, Text: Text{Message: full.Message}})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: logOnly, Status: run.AttemptSucceeded, Text: Text{LogKey: full.LogKey}})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: resultsOnly, Status: run.AttemptFailed, Text: Text{RunResultsURI: full.RunResultsURI}})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: clean, Status: run.AttemptSucceeded})
		theirAttempt := ref(0)
		store.PlantAttempt(t, theirs, otherRun, PlantedAttempt{Ref: theirAttempt, Status: run.AttemptFailed, Text: full})

		n, err := store.CountHoldingFailureText(ctx, mine)
		require.NoError(t, err)
		assert.Equal(t, int64(3), n)

		var batches []int64
		for range 3 {
			n, err := store.EraseTenantBatch(ctx, mine, 2)
			require.NoError(t, err)
			batches = append(batches, n)
		}
		assert.Equal(t, []int64{2, 1, 0}, batches, "two, then the last one, then nothing left")

		for _, r := range []failuretext.AttemptRef{message, logOnly, resultsOnly, clean} {
			assert.Equal(t, Text{}, textOf(t, store, mine, r), "attempt %s", r)
		}
		n, err = store.CountHoldingFailureText(ctx, mine)
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.Equal(t, full, textOf(t, store, theirs, theirAttempt), "another tenant's attempt keeps its text")
		n, err = store.CountHoldingFailureText(ctx, theirs)
		require.NoError(t, err)
		assert.Equal(t, int64(1), n)
	})

	t.Run("named attempts are found with their status and whether they hold failure text, the tenant's alone", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		runID, otherRun := store.PlantRun(t, mine, run.RunStatusRunning, at(0)), store.PlantRun(t, theirs, run.RunStatusFailed, at(0))
		failed, open, clean := ref(0), ref(1), ref(0)
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: failed, Status: run.AttemptFailed, Text: full})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: open, Status: run.AttemptRunning})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: clean, Status: run.AttemptSucceeded})
		theirAttempt := ref(0)
		store.PlantAttempt(t, theirs, otherRun, PlantedAttempt{Ref: theirAttempt, Status: run.AttemptFailed, Text: full})
		unknown := ref(0)
		otherNumber := failuretext.AttemptRef{TaskID: failed.TaskID, Attempt: 7}

		got, err := store.FindAttempts(ctx, mine, []failuretext.AttemptRef{open, unknown, clean, theirAttempt, failed, otherNumber})

		require.NoError(t, err)
		want := []failuretext.AttemptState{
			{Ref: failed, Status: run.AttemptFailed, HoldsFailureText: true},
			{Ref: open, Status: run.AttemptRunning},
			{Ref: clean, Status: run.AttemptSucceeded},
		}
		slices.SortFunc(want, func(a, b failuretext.AttemptState) int { return a.Ref.Compare(b.Ref) })
		assert.Equal(t, want, got, "ordered by task id then attempt, leaving out what the tenant does not hold")
	})

	t.Run("named attempts lose their failure text, and a second failed-log erasure finds nothing to erase", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		runID, otherRun := store.PlantRun(t, mine, run.RunStatusFailed, at(0)), store.PlantRun(t, theirs, run.RunStatusFailed, at(0))
		first, kept, clean := ref(0), ref(0), ref(0)
		retry := failuretext.AttemptRef{TaskID: first.TaskID, Attempt: 1}
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: first, Status: run.AttemptFailed, Text: full})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: retry, Status: run.AttemptFailed, Text: Text{LogKey: full.LogKey}})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: kept, Status: run.AttemptFailed, Text: full})
		store.PlantAttempt(t, mine, runID, PlantedAttempt{Ref: clean, Status: run.AttemptSucceeded})
		theirAttempt := ref(0)
		store.PlantAttempt(t, theirs, otherRun, PlantedAttempt{Ref: theirAttempt, Status: run.AttemptFailed, Text: full})
		named := []failuretext.AttemptRef{first, retry, clean, theirAttempt, ref(0)}

		n, err := store.EraseAttempts(ctx, mine, named)

		require.NoError(t, err)
		assert.Equal(t, int64(2), n, "the two named attempts that held text")
		assert.Equal(t, Text{}, textOf(t, store, mine, first))
		assert.Equal(t, Text{}, textOf(t, store, mine, retry))
		assert.Equal(t, full, textOf(t, store, mine, kept), "an attempt no one named keeps its text")
		assert.Equal(t, full, textOf(t, store, theirs, theirAttempt), "another tenant's attempt keeps its text")

		n, err = store.EraseAttempts(ctx, mine, named)
		require.NoError(t, err)
		assert.Zero(t, n)
	})
}
