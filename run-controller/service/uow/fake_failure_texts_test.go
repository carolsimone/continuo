package uow_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// plantedTexts is the fake the contract suite drives, with a way to plant
// runs and attempts through it and read their text back.
type plantedTexts struct{ *uow.FakeFailureTexts }

func (p plantedTexts) PlantRun(_ *testing.T, tenantID string, status run.RunStatus, createdAt time.Time) uuid.UUID {
	id := uuid.New()
	p.PutRun(tenantID, id, status, createdAt)
	return id
}

func (p plantedTexts) PlantAttempt(_ *testing.T, tenantID string, runID uuid.UUID, a repositorytest.PlantedAttempt) {
	p.PutAttempt(uow.StoredAttemptText{
		TenantID: tenantID, RunID: runID, Ref: a.Ref, Status: a.Status,
		Message: a.Text.Message, LogKey: a.Text.LogKey, RunResultsURI: a.Text.RunResultsURI,
	})
}

func (p plantedTexts) TextOf(_ *testing.T, tenantID string, ref failuretext.AttemptRef) (repositorytest.Text, bool) {
	a, ok := p.Attempt(tenantID, ref)
	return repositorytest.Text{Message: a.Message, LogKey: a.LogKey, RunResultsURI: a.RunResultsURI}, ok
}

// The fake holds the behaviour every FailureTextRepository shares, as the
// Postgres adapter does (TestFailureTextRepository_HoldsTheFailureTextContract),
// so a test that erases through the fake sees what production would erase.
func TestFakeFailureTexts_HoldsTheFailureTextContract(t *testing.T) {
	repositorytest.RunFailureTextContract(t, func(*testing.T) repositorytest.FailureTextStore {
		return plantedTexts{uow.NewFakeFailureTexts(func() bool { return true })}
	})
}

// A write with no transaction open is refused and changes nothing, as the
// Postgres adapter refuses it (TestFailureTextRepository_RefusesToEraseOutsideATransaction).
func TestFakeFailureTexts_RefusesToEraseOutsideATransaction(t *testing.T) {
	fake := uow.NewFakeFailureTexts(func() bool { return false })
	ref := failuretext.AttemptRef{TaskID: uuid.New()}
	fake.PutAttempt(uow.StoredAttemptText{TenantID: "acme", Ref: ref, Status: run.AttemptFailed, Message: "boom"})

	_, err := fake.EraseTenantBatch(t.Context(), "acme", 10)
	if err == nil {
		t.Fatal("EraseTenantBatch outside a transaction: want an error")
	}
	_, err = fake.EraseAttempts(t.Context(), "acme", []failuretext.AttemptRef{ref})
	if err == nil {
		t.Fatal("EraseAttempts outside a transaction: want an error")
	}
	if a, _ := fake.Attempt("acme", ref); a.Message != "boom" {
		t.Fatalf("message after refused failed-log erasures = %q, want it kept", a.Message)
	}
}
