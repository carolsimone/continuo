package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/outbox/outboxtest"
)

// The fake outbox holds the behaviour every outbox.Repository shares, as
// pkg/outbox's Postgres repository does (TestPostgresRepository_HoldsTheOutboxContract),
// so a test that reads the entries it holds sees what production would store.
func TestFakeOutboxRepository_HoldsTheOutboxContract(t *testing.T) {
	outboxtest.RunRepositoryContract(t, func(*testing.T) outbox.Repository {
		return &fakes.FakeOutboxRepository{}
	})
}
