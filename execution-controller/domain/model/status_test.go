package model_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/stretchr/testify/assert"
)

func TestStatusInFlight(t *testing.T) {
	assert.ElementsMatch(t,
		[]model.Status{model.StatusReserved, model.StatusStarting, model.StatusRunning, model.StatusTerminating},
		model.InFlightStatuses())
	for _, s := range model.AllStatuses() {
		want := s == model.StatusReserved || s == model.StatusStarting || s == model.StatusRunning || s == model.StatusTerminating
		assert.Equal(t, want, s.InFlight(), s)
	}
}

func TestAllStatuses(t *testing.T) {
	assert.ElementsMatch(t, []model.Status{
		model.StatusPending, model.StatusBlocked, model.StatusGated, model.StatusReserved, model.StatusStarting,
		model.StatusRunning, model.StatusTerminating, model.StatusDone, model.StatusFailed, model.StatusSkipped,
	}, model.AllStatuses())
}

// TestTransitions walks every (from, to) pair: exactly these moves are legal.
// Recording an outcome on a done row is not a move (the status stays done).
func TestTransitions(t *testing.T) {
	legal := map[[2]model.Status]bool{
		{model.StatusPending, model.StatusReserved}:     true, // claim
		{model.StatusPending, model.StatusDone}:         true, // stopped before its claim
		{model.StatusPending, model.StatusTerminating}:  true, // stopped, and a Job of its attempt exists
		{model.StatusBlocked, model.StatusPending}:      true, // upstreams succeeded
		{model.StatusBlocked, model.StatusSkipped}:      true, // an upstream failed
		{model.StatusGated, model.StatusPending}:        true, // the candidate schema exists: a root queues
		{model.StatusGated, model.StatusBlocked}:        true, // the candidate schema exists: a node waits for its upstreams
		{model.StatusGated, model.StatusSkipped}:        true, // the candidate schema could not be created
		{model.StatusReserved, model.StatusStarting}:    true, // Job created
		{model.StatusReserved, model.StatusPending}:     true, // transient failure, or stale reservation
		{model.StatusReserved, model.StatusFailed}:      true, // could not be deployed
		{model.StatusReserved, model.StatusDone}:        true, // stopped before its Job was created
		{model.StatusReserved, model.StatusTerminating}: true, // stopped, and a Job of its attempt exists
		{model.StatusStarting, model.StatusRunning}:     true, // main container started
		{model.StatusStarting, model.StatusTerminating}: true, // start error or start timeout: Job deleted
		{model.StatusStarting, model.StatusDone}:        true, // ended before it was seen running
		{model.StatusRunning, model.StatusTerminating}:  true, // Job deleted while its container runs
		{model.StatusRunning, model.StatusDone}:         true, // ended
		{model.StatusTerminating, model.StatusDone}:     true, // its pods are gone
	}
	for _, from := range model.AllStatuses() {
		for _, to := range model.AllStatuses() {
			assert.Equal(t, legal[[2]model.Status{from, to}], model.CanMove(from, to), "%s → %s", from, to)
		}
	}
}

func TestCanMove_PendingAndReservedCanEndDone(t *testing.T) {
	assert.True(t, model.CanMove(model.StatusPending, model.StatusDone))
	assert.True(t, model.CanMove(model.StatusReserved, model.StatusDone))
	assert.False(t, model.CanMove(model.StatusBlocked, model.StatusDone), "a blocked row belongs to a release leg")
}
