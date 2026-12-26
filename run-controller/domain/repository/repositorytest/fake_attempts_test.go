package repositorytest

import (
	"testing"

	"github.com/google/uuid"
)

// plantedAttempts is the fake with a way to plant a task: it keeps attempts of
// any task, so a task needs no row of its own.
type plantedAttempts struct{ *FakeAttempts }

func (plantedAttempts) PlantTask(*testing.T) uuid.UUID { return uuid.New() }

func TestFakeAttempts_HoldsTheAttemptContract(t *testing.T) {
	RunAttemptContract(t, func(*testing.T) AttemptStore { return plantedAttempts{&FakeAttempts{}} })
}
