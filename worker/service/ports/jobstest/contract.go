// Package jobstest holds the contract of the reads of ports.Jobs (Observe,
// ObserveLive and Changes) and of the Jobs it lists and adopts, so the attempt owner's fake and the Kubernetes
// adapter are held to the same behaviour by the same assertions.
package jobstest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MemoryLimitBytes is the memory limit a Cluster gives the main container of
// every Job a test creates or holds in it: 1 GiB.
const MemoryLimitBytes = int64(1) << 30

// NoMaximum is the maximum Job size of a project that has none.
var NoMaximum model.JobAmounts

// Cluster is a ports.Jobs whose watch runs, with the ways a test changes what
// Kubernetes holds of a Job, as the Job controller and the kubelet would. The
// main container of each of its Jobs may use MemoryLimitBytes of memory.
type Cluster interface {
	ports.Jobs
	// AddPod gives the Job of the name its pod, which waits for a machine,
	// FindNoMachine writes on that pod why no machine can take it, as the
	// scheduler does, and GiveMachine gives it the machine of the name machine.
	AddPod(t testing.TB, name string)
	FindNoMachine(t testing.TB, name, why string)
	GiveMachine(t testing.TB, name, machine string)
	// StartMain gives the Job of the name a pod whose main container runs.
	StartMain(t testing.TB, name string)
	// EndMain makes that container exit with exit code 0, so its pod
	// succeeds and the Job completes.
	EndMain(t testing.TB, name string)
	// HoldUnwatched puts a Job of the name in Kubernetes, with one pod, that
	// the watch never delivers: a Job that does not carry the worker's label.
	HoldUnwatched(t testing.TB, name string)
}

// changeWait is how long a change may take to reach Changes.
const changeWait = 30 * time.Second

// RunReadContract holds the cluster newCluster builds to the behaviour every
// ports.Jobs shares: ObserveLive shows a change as soon as it is written,
// Observe shows it once its change arrived on Changes (a Delete included),
// Observe reads live a Job the watch's copy does not hold, and a pod has its
// machine since the watch showed it and shows until then why it has none. Each
// test gets a cluster of its own, holding no Job.
func RunReadContract(t *testing.T, newCluster func(t *testing.T) Cluster) {
	t.Helper()
	ctx := context.Background()

	t.Run("a Job never created reads absent with no pod", func(t *testing.T) {
		c := newCluster(t)
		for read, observe := range map[string]func(context.Context, string) (attempt.Observation, error){
			"Observe": c.Observe, "ObserveLive": c.ObserveLive,
		} {
			obs, err := observe(ctx, "never-created")
			require.NoError(t, err, read)
			assert.Equal(t, attempt.Observation{}, obs, read)
		}
	})

	t.Run("a Job lists the attempt of a task it was created for", func(t *testing.T) {
		c := newCluster(t)
		ready := time.Date(2026, 12, 26, 9, 0, 0, 123_000_000, time.UTC)
		task := protocol.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: "fct_orders", Schedule: "daily", Run: "r-1", Task: "t-1",
			Number: 2, Release: "rel-7", TaskReadyAt: ready, DispatchedAt: ready.Add(1500 * time.Millisecond)}
		_, _, err := c.Create(ctx, "a-1", 1, recipeOf("job-1"), &task, NoMaximum)
		require.NoError(t, err)
		_, _, err = c.Create(ctx, "a-2", 2, recipeOf("job-2"), nil, NoMaximum)
		require.NoError(t, err)

		listed, err := c.List(ctx)

		require.NoError(t, err)
		tasks := map[string]*protocol.TaskAttempt{}
		for _, j := range listed {
			tasks[j.Name] = j.Task
		}
		assert.Equal(t, map[string]*protocol.TaskAttempt{"job-1": &task, "job-2": nil}, tasks, "a worker that restarted knows whose Job it finds")
	})

	t.Run("a Job lists where the size of its containers comes from", func(t *testing.T) {
		c := newCluster(t)
		compile, none, asked := recipeOf("job-1"), recipeOf("job-2"), recipeOf("job-3")
		compile.Job.Project, compile.Job.SizeGroup = "sales", model.SizeGroupCompile
		none.Job.Project, none.Job.SizeGroup = "", ""
		asked.Job.Project, asked.Job.SizeGroup, asked.Job.Asked = "sales", model.SizeGroupDbt, model.JobAmounts{MemoryBytes: 2 << 30}
		for i, r := range []recipe.Recipe{compile, none, asked} {
			_, _, err := c.Create(ctx, fmt.Sprintf("a-%d", i), uint64(i+1), r, nil, NoMaximum)
			require.NoError(t, err)
		}

		listed, err := c.List(ctx)

		require.NoError(t, err)
		sizeKey := map[string]jobsize.Key{}
		for _, j := range listed {
			sizeKey[j.Name] = j.SizeKey
		}
		assert.Equal(t, map[string]jobsize.Key{"job-1": {Project: "sales", Group: model.SizeGroupCompile}, "job-2": {},
			"job-3": {Project: "sales", Group: model.SizeGroupDbt, MemoryAsked: true}}, sizeKey)
	})

	t.Run("a Job is held with the memory limit of its recipe's main container", func(t *testing.T) {
		c := newCluster(t)
		// The pod of a recipe with outputs runs the recipe's main container
		// before the stage-out step, which has a limit of its own.
		stagesOut := recipeOf("job-2")
		stagesOut.Scratch, stagesOut.Outputs = []string{"out"}, []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json"}}
		for i, r := range []recipe.Recipe{recipeOf("job-1"), stagesOut} {
			att := fmt.Sprintf("a-%d", i)
			for _, sentAgain := range []bool{false, true} {
				held, adopted, err := c.Create(ctx, att, uint64(i+1), r, nil, NoMaximum)
				require.NoError(t, err)
				assert.Equal(t, sentAgain, adopted)
				assert.Equal(t, MemoryLimitBytes, held.MemoryLimitBytes, "%s, adopted %t", r.Job.Name, adopted)
				assert.Equal(t, []string{r.Job.Name, att}, []string{held.Name, held.Attempt})
			}
		}

		listed, err := c.List(ctx)

		require.NoError(t, err)
		limits := map[string]int64{}
		for _, j := range listed {
			limits[j.Name] = j.MemoryLimitBytes
		}
		assert.Equal(t, map[string]int64{"job-1": MemoryLimitBytes, "job-2": MemoryLimitBytes}, limits, "a worker that restarted knows the limit of a Job it finds")
	})

	t.Run("a Job that follows a memory kill has twice the memory, up to the maximum, and lists so", func(t *testing.T) {
		c := newCluster(t)
		want := map[string]int64{}
		wantKey := map[string]jobsize.Key{}
		for i, k := range []struct {
			name      string
			kills     int32
			most      int64
			limit     int64
			raised    bool
			atMaximum bool
		}{
			{"job-1", 0, 8 * MemoryLimitBytes, MemoryLimitBytes, false, false},
			{"job-2", 1, 8 * MemoryLimitBytes, 2 * MemoryLimitBytes, true, false},
			{"job-3", 2, 2 * MemoryLimitBytes, 2 * MemoryLimitBytes, true, true},
		} {
			r := recipeOf(k.name)
			r.Job.MemoryKills = k.kills
			want[k.name] = k.limit
			wantKey[k.name] = jobsize.Key{Project: r.Job.Project, Group: r.Job.SizeGroup, MemoryRaised: k.raised, AtMaximum: k.atMaximum}
			held, _, err := c.Create(ctx, fmt.Sprintf("a-%d", i), uint64(i+1), r, nil, model.JobAmounts{MemoryBytes: k.most})
			require.NoError(t, err)
			assert.Equal(t, k.limit, held.MemoryLimitBytes, k.name)
			assert.Equal(t, wantKey[k.name], held.SizeKey, k.name)
			// The Job keeps what it was created with, whatever the maximum is by the
			// time the Run is sent again.
			held, adopted, err := c.Create(ctx, fmt.Sprintf("a-%d", i), uint64(i+1), r, nil, model.JobAmounts{MemoryBytes: 64 * MemoryLimitBytes})
			require.NoError(t, err)
			assert.True(t, adopted, k.name)
			assert.Equal(t, wantKey[k.name], held.SizeKey, k.name)
		}

		listed, err := c.List(ctx)

		require.NoError(t, err)
		limits, keys := map[string]int64{}, map[string]jobsize.Key{}
		for _, j := range listed {
			limits[j.Name], keys[j.Name] = j.MemoryLimitBytes, j.SizeKey
		}
		assert.Equal(t, want, limits)
		assert.Equal(t, wantKey, keys, "a worker that restarted knows whether the Job is at its project's maximum")
	})

	t.Run("a Job the watch's copy does not hold reads live", func(t *testing.T) {
		c := newCluster(t)
		c.HoldUnwatched(t, "job-x")
		obs, err := c.Observe(ctx, "job-x")
		require.NoError(t, err)
		assert.True(t, obs.JobPresent)
		assert.Len(t, obs.Pods, 1)
		live, err := c.ObserveLive(ctx, "job-x")
		require.NoError(t, err)
		assert.Equal(t, live, obs)
	})

	t.Run("a deleted Job reads deleting or gone live at once and from the watch's copy once it arrived", func(t *testing.T) {
		c := newCluster(t)
		_, _, err := c.Create(ctx, "a-1", 1, recipeOf("job-1"), nil, NoMaximum)
		require.NoError(t, err)
		ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return o.JobPresent })
		require.NoError(t, c.Delete(ctx, "job-1"))
		deleted := func(o attempt.Observation) bool { return !o.JobPresent || o.JobDeleting }
		live, err := c.ObserveLive(ctx, "job-1")
		require.NoError(t, err)
		assert.True(t, deleted(live), "a deleted Job reads deleting or gone live at once: %+v", live)
		ObservedOnceChanged(t, c, "job-1", deleted)
	})

	t.Run("a pod has its machine since the watch showed it", func(t *testing.T) {
		c := newCluster(t)
		_, _, err := c.Create(ctx, "a-1", 1, recipeOf("job-1"), nil, NoMaximum)
		require.NoError(t, err)
		c.AddPod(t, "job-1")
		waiting := ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 })
		assert.NotEmpty(t, waiting.Pods[0].Name)
		assert.Empty(t, waiting.Pods[0].MachineName, "the pod waits for a machine")
		assert.Zero(t, waiting.Pods[0].HasMachineAt)
		assert.Empty(t, waiting.Pods[0].NoMachineReason, "Kubernetes has not said why yet")

		const why = "0/3 nodes are available: 3 Insufficient memory."
		c.FindNoMachine(t, "job-1", why)
		refused := ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 && o.Pods[0].NoMachineReason != "" })
		assert.Equal(t, why, refused.Pods[0].NoMachineReason)
		assert.Empty(t, refused.Pods[0].MachineName, "the pod still waits for a machine")

		before := time.Now()
		c.GiveMachine(t, "job-1", "machine-1")
		placed := ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 && !o.Pods[0].HasMachineAt.IsZero() })
		assert.Equal(t, waiting.Pods[0].Name, placed.Pods[0].Name)
		assert.Equal(t, "machine-1", placed.Pods[0].MachineName)
		assert.Empty(t, placed.Pods[0].NoMachineReason, "the pod has its machine")
		assert.WithinRange(t, placed.Pods[0].HasMachineAt, before, time.Now(), "the worker's own clock, not Kubernetes' whole second")
		assert.WithinRange(t, placed.Pods[0].ScheduledAt, before.Truncate(time.Second), time.Now(), "Kubernetes' whole second")
		assert.Zero(t, placed.Pods[0].ScheduledAt.Nanosecond())
		live, err := c.ObserveLive(ctx, "job-1")
		require.NoError(t, err)
		assert.Equal(t, placed, live)
	})

	t.Run("a change shows live at once and from the watch's copy once it arrived", func(t *testing.T) {
		c := newCluster(t)
		r := recipeOf("job-1")
		_, adopted, err := c.Create(ctx, "a-1", 1, r, nil, NoMaximum)
		require.NoError(t, err)
		require.False(t, adopted)
		live, err := c.ObserveLive(ctx, "job-1")
		require.NoError(t, err)
		assert.True(t, live.JobPresent, "a created Job reads present live at once")
		assert.Empty(t, live.Pods, "no pod yet")
		ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return o.JobPresent })

		c.StartMain(t, "job-1")
		live, err = c.ObserveLive(ctx, "job-1")
		require.NoError(t, err)
		_, started := live.MainRunningSince()
		assert.True(t, started, "a started container reads live at once: %+v", live)
		ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { _, ok := o.MainRunningSince(); return ok })

		c.EndMain(t, "job-1")
		live, err = c.ObserveLive(ctx, "job-1")
		require.NoError(t, err)
		assert.True(t, live.Ended(), "an ended attempt reads ended live at once: %+v", live)
		assert.True(t, live.JobSucceeded)
		require.Len(t, live.Pods, 1)
		assert.Equal(t, r.Containers[0].Name, live.Pods[0].Main.Name)
		assert.True(t, live.Pods[0].Main.Terminated)
		assert.Equal(t, int32(0), live.Pods[0].Main.ExitCode)
		copied := ObservedOnceChanged(t, c, "job-1", func(o attempt.Observation) bool { return o.Ended() && o.JobSucceeded })
		assert.Equal(t, live, copied, "the watch's copy holds what the live read showed")
	})
}

// ObservedOnceChanged reads Changes until a change of the Job of the name
// arrives after which Observe shows what done accepts, and returns what it
// showed; it fails the test when none does within changeWait. The changes of
// a Job arrive in order, so the copy shows the last one written once its
// change arrived.
func ObservedOnceChanged(t testing.TB, jobs ports.Jobs, name string, done func(attempt.Observation) bool) attempt.Observation {
	t.Helper()
	timeout := time.After(changeWait)
	var last attempt.Observation
	for {
		select {
		case got := <-jobs.Changes():
			if got != name {
				continue
			}
			obs, err := jobs.Observe(context.Background(), name)
			require.NoError(t, err)
			if last = obs; done(obs) {
				return obs
			}
		case <-timeout:
			require.FailNow(t, "the watch's copy never showed the change of Job "+name, "last read: %+v", last)
		}
	}
}

// recipeOf is a recipe of the Job of the name whose one container runs an
// image the API server accepts.
func recipeOf(name string) recipe.Recipe {
	return recipe.Recipe{Version: recipe.Version,
		Job: recipe.Job{Name: name, Kind: recipe.KindTask, Labels: map[string]string{"app": "dbt-job"},
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true},
		Containers: []recipe.Container{{Name: "dbt-job", Image: "registry.k8s.io/pause:3.10", Profile: recipe.ProfileBase}}}
}
