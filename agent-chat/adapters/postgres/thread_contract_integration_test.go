//go:build integration

package postgres_test

import (
	"testing"

	"github.com/carolsimone/continuo/agent-chat/adapters/postgres"
	"github.com/carolsimone/continuo/agent-chat/domain/repository"
	"github.com/carolsimone/continuo/agent-chat/domain/repository/repositorytest"
)

// The Postgres adapter holds the same contract as the fake the session tests
// use.
func TestThreadRepository_HoldsTheContract(t *testing.T) {
	repositorytest.RunThreadContract(t, func(t *testing.T) repository.ThreadRepository {
		return postgres.NewThreadRepository(newTestDB(t))
	})
}
