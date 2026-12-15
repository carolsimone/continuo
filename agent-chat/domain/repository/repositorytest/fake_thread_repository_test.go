package repositorytest

import (
	"testing"

	"github.com/carolsimone/continuo/agent-chat/domain/repository"
)

func TestFakeThreadRepository_HoldsTheContract(t *testing.T) {
	RunThreadContract(t, func(*testing.T) repository.ThreadRepository { return NewFakeThreadRepository() })
}
