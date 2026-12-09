package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/stretchr/testify/assert"
)

// A repository the test did not give the fake is named when the code under
// test asks for it, instead of a nil repository that fails later with a nil
// pointer dereference far from its cause.
func TestAnUnsetRepositoryNamesItselfWhenAskedFor(t *testing.T) {
	u := &fakes.FakeUnitOfWork{}
	for field, ask := range map[string]func(){
		"Outbox":              func() { u.OutboxRepo() },
		"Deployments":         func() { u.DeploymentsRepo() },
		"ValidationAggregate": func() { u.ValidationAggregateRepo() },
		"Cancelled":           func() { u.CancelledRunsRepo() },
		"WorkerIntents":       func() { u.WorkerIntentsRepo() },
		"MessageProcessing":   func() { u.MessageProcessingRepo() },
	} {
		assert.PanicsWithValue(t, "FakeUnitOfWork."+field+" is not set: the code under test asked for it, so give the test one", ask, field)
	}
}
