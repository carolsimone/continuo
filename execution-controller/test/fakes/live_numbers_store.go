package fakes

import (
	"context"
	"slices"
	"sync"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeLiveNumbersStore is a ports.LiveNumbersStore in memory, which never forgets an
// attempt. The Redis adapter (adapters/redis.LiveNumbersStore) is held to the same
// contract (portstest.RunLiveNumbersStoreContract).
type FakeLiveNumbersStore struct {
	mu       sync.Mutex
	attempts map[uuid.UUID]model.KeptNumbers
}

var _ ports.LiveNumbersStore = (*FakeLiveNumbersStore)(nil)

// NewFakeLiveNumbersStore returns an empty store.
func NewFakeLiveNumbersStore() *FakeLiveNumbersStore {
	return &FakeLiveNumbersStore{attempts: map[uuid.UUID]model.KeptNumbers{}}
}

func (s *FakeLiveNumbersStore) Keep(_ context.Context, attempt uuid.UUID, numbers model.KeptNumbers) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if numbers.SameQueries {
		held, ok := s.attempts[attempt]
		if !ok {
			return ports.ErrNoQueryList
		}
		numbers.SoFar.Queries, numbers.SameQueries = held.SoFar.Queries, false
	}
	numbers.SoFar.Queries = slices.Clone(numbers.SoFar.Queries)
	s.attempts[attempt] = numbers
	return nil
}

func (s *FakeLiveNumbersStore) Read(_ context.Context, attempts ...uuid.UUID) (map[uuid.UUID]model.KeptNumbers, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	held := map[uuid.UUID]model.KeptNumbers{}
	for _, attempt := range attempts {
		if numbers, found := s.attempts[attempt]; found {
			held[attempt] = numbers
		}
	}
	return held, nil
}
