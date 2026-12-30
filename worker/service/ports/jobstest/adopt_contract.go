package jobstest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AdoptCluster is a Cluster that can also hold a Job an
// execution-controller of an earlier version created itself.
type AdoptCluster interface {
	Cluster
	// HoldEarlier puts in Kubernetes a Job of the name, with one pod whose
	// main container runs, that carries labels and no worker label, and
	// whose active deadline is deadline (none when zero), as an
	// execution-controller of an earlier version created it.
	HoldEarlier(t testing.TB, name string, labels map[string]string, deadline time.Duration)
}

// earlierLabels are the labels an execution-controller of an earlier version
// gave the Job of attempt 1 of task t-1.
func earlierLabels() map[string]string {
	return map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1", "run-id": "r-1"}
}

// RunAdoptContract holds the cluster newCluster builds to the behaviour every
// ports.Jobs shares when it adopts a Job it did not create (Adopt): it adopts
// a Job of the name that carries no worker label, every label the Claim
// names and an active deadline, noting the worker's label and the attempt's
// notes on it, so List lists it and Observe reads it with its pod; it adopts
// no other Job. Two adoptions of one Job for one attempt at once both find it
// adopted. Each test gets a cluster of its own, holding no Job.
func RunAdoptContract(t *testing.T, newCluster func(t *testing.T) AdoptCluster) {
	t.Helper()
	ctx := context.Background()
	claimed := protocol.AdoptableJob{Name: "job-e", Labels: map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "1"}}

	t.Run("a Job of the name with every label, no worker label and a deadline is adopted", func(t *testing.T) {
		c := newCluster(t)
		c.HoldEarlier(t, "job-e", earlierLabels(), 75*time.Minute)

		held, adopted, err := c.Adopt(ctx, "a-1", 7, claimed)

		require.NoError(t, err)
		require.True(t, adopted)
		assert.Equal(t, "job-e", held.Name)
		assert.Equal(t, "a-1", held.Attempt)
		assert.Equal(t, uint64(7), held.Intent, "the Claim's number stands for the intent the worker acted on")
		assert.Equal(t, "r-1", held.Run)
		assert.Equal(t, 75*time.Minute, held.Limits.Deadline)
		assert.Equal(t, 75*time.Minute, held.Limits.Start, "the Job's deadline bounds its start too")
		assert.Zero(t, held.Limits.Machine, "both count from the Job's creation")
		assert.True(t, held.StopOnStartError)
		assert.False(t, held.CreatedAt.IsZero(), "the Job's own creation")
		assert.Equal(t, MemoryLimitBytes, held.MemoryLimitBytes, "the limit of the Job's own main container")
		assert.Nil(t, held.Sealed)
		listed, err := c.List(ctx)
		require.NoError(t, err)
		require.Len(t, listed, 1, "the worker lists the Job it adopted")
		assert.Equal(t, held.Attempt, listed[0].Attempt)
		assert.Equal(t, held.Intent, listed[0].Intent)
		assert.Equal(t, held.MemoryLimitBytes, listed[0].MemoryLimitBytes)
		obs, err := c.Observe(ctx, "job-e")
		require.NoError(t, err)
		assert.True(t, obs.JobPresent)
		assert.Len(t, obs.Pods, 1, "the Job's pod, which carries no worker label, is read")
	})

	t.Run("a Job adopted for the attempt already is adopted again, with the notes it carries", func(t *testing.T) {
		c := newCluster(t)
		c.HoldEarlier(t, "job-e", earlierLabels(), 75*time.Minute)
		first, adopted, err := c.Adopt(ctx, "a-1", 7, claimed)
		require.NoError(t, err)
		require.True(t, adopted)

		again, adopted, err := c.Adopt(ctx, "a-1", 9, claimed)

		require.NoError(t, err)
		require.True(t, adopted, "an adoption tried again, by a check and a stop at once, finds the Job adopted")
		assert.Equal(t, first.Intent, again.Intent, "the first adoption's notes stand")
		_, adopted, err = c.Adopt(ctx, "a-2", 9, claimed)
		require.NoError(t, err)
		assert.False(t, adopted, "a Job adopted for one attempt is never adopted for another")
	})

	t.Run("two adoptions of one Job for the attempt at once both find it adopted", func(t *testing.T) {
		c := newCluster(t)
		type answer struct {
			held    ports.HeldJob
			adopted bool
			err     error
		}
		// Five races, so that the API server refuses a patch that lost its
		// race (a conflict) in nearly every run, not only in a lucky one.
		for i := range 5 {
			job := protocol.AdoptableJob{Name: fmt.Sprintf("job-e-%d", i), Labels: claimed.Labels}
			c.HoldEarlier(t, job.Name, earlierLabels(), 75*time.Minute)
			answers := make(chan answer, 2)
			start := make(chan struct{})
			for _, intent := range []uint64{7, 9} {
				go func() {
					<-start
					held, adopted, err := c.Adopt(ctx, fmt.Sprintf("a-%d", i), intent, job)
					answers <- answer{held, adopted, err}
				}()
			}
			close(start)

			var got []answer
			for range 2 {
				select {
				case a := <-answers:
					got = append(got, a)
				case <-time.After(30 * time.Second):
					t.Fatalf("an adoption of %s gave no answer within 30 seconds", job.Name)
				}
			}

			for _, a := range got {
				require.NoError(t, a.err, "an adoption that loses the race finds the Job adopted, and is no error")
				assert.True(t, a.adopted)
			}
			assert.Equal(t, got[0].held.Intent, got[1].held.Intent, "both answer with the notes of the adoption that won")
		}
	})

	t.Run("a Job that lacks a label the Claim names is not adopted", func(t *testing.T) {
		c := newCluster(t)
		other := earlierLabels()
		other["attempt"] = "2"
		c.HoldEarlier(t, "job-e", other, 75*time.Minute)

		_, adopted, err := c.Adopt(ctx, "a-1", 7, claimed)

		require.NoError(t, err)
		assert.False(t, adopted)
		listed, err := c.List(ctx)
		require.NoError(t, err)
		assert.Empty(t, listed)
	})

	t.Run("a Job with no deadline is not adopted", func(t *testing.T) {
		c := newCluster(t)
		c.HoldEarlier(t, "job-e", earlierLabels(), 0)

		_, adopted, err := c.Adopt(ctx, "a-1", 7, claimed)

		require.NoError(t, err)
		assert.False(t, adopted, "the worker follows only a Job whose deadline Kubernetes enforces")
	})

	t.Run("no Job of the name is adopted when none exists", func(t *testing.T) {
		c := newCluster(t)

		_, adopted, err := c.Adopt(ctx, "a-1", 7, claimed)

		require.NoError(t, err)
		assert.False(t, adopted)
	})

	t.Run("a Job the worker created is never adopted for another attempt", func(t *testing.T) {
		c := newCluster(t)
		_, _, err := c.Create(ctx, "a-1", 1, recipeOf("job-1"), nil, NoMaximum)
		require.NoError(t, err)

		_, adopted, err := c.Adopt(ctx, "a-2", 9, protocol.AdoptableJob{Name: "job-1", Labels: map[string]string{"app": "dbt-job"}})

		require.NoError(t, err)
		assert.False(t, adopted)
		listed, err := c.List(ctx)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, "a-1", listed[0].Attempt, "its notes stay those of its own attempt")
	})
}
