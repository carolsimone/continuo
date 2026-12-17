// Package checkjobstest holds the contract of ports.CheckJobs, which the
// worker's Kubernetes adapter keeps against a real API server
// (adapters/k8sjobs), and Fake, the check Jobs in memory, which keeps it too.
package checkjobstest

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Ending is how one container of a check Job's pod behaves: it ends with
// Exit, leaving Message as its termination message, or, with Waiting set
// (a Kubernetes reason such as "ErrImagePull" and its message), never starts.
type Ending struct {
	Exit    int32
	Message string
	Waiting string
}

// Behaviour is how the next check Job's pod behaves: NoPod keeps it from
// ever being created; otherwise each container behaves as Containers says,
// and one it does not name ends with exit code 0.
type Behaviour struct {
	NoPod      bool
	Containers map[string]Ending
}

// Cluster is a ports.CheckJobs with the ways a test plays the cluster: how
// the pod of the next check Job behaves, a check Job an earlier worker left,
// and which check Jobs are left.
type Cluster interface {
	ports.CheckJobs
	// Next makes the pod of the next check Job behave as b.
	Next(t testing.TB, b Behaviour)
	// Leave adds a check Job of the worker, as a worker that stopped while it
	// ran its checks would leave it, named name.
	Leave(t testing.TB, name string)
	// Left lists the check Jobs of the worker that exist.
	Left(t testing.TB) []string
}

// job is a check Job of two init containers and two main containers, with
// short time limits, so a pod that never starts is given up within
// seconds.
func job() recipe.Recipe {
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: "warehouse", Kind: "warehouse", StartTimeoutSeconds: 3, DeadlineSeconds: 20},
		Scratch: []string{"tmp"},
		Containers: []recipe.Container{
			{Name: "first", Init: true, Image: "ghcr.io/carolsimone/continuo-dbt@sha256:2c41", Command: []string{"/mask", "install", "/tmp"},
				Profile: recipe.ProfileNonroot, Mounts: []recipe.Mount{{Scratch: "tmp", Path: "/tmp"}}},
			{Name: "second", Init: true, Image: "ghcr.io/carolsimone/continuo-worker@sha256:1", Command: []string{"worker", "stage-in"}, Profile: recipe.ProfileNonroot},
			{Name: "third", Image: "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:3", Command: []string{"continuo-runtime", "--version"}, Profile: recipe.ProfileNonroot},
			{Name: "fourth", Image: "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:3", Command: []string{"continuo-runtime", "--version"}, Profile: recipe.ProfileNonroot},
		}}
}

// RunContract holds the cluster newCluster builds, with no check Job, to the
// behaviour every ports.CheckJobs shares: every container of the Job is in
// its outcome, in the recipe's order, with its exit code and termination
// message, or the reason it could not start; a pod that never starts is
// given up at the Job's start timeout; and no check Job is left once
// RunCheckJob returned, while DeleteCheckJobs deletes one an earlier worker
// left.
func RunContract(t *testing.T, newCluster func(t *testing.T) Cluster) {
	ctx := context.Background()
	t.Run("every container that ended is in the outcome, in the recipe's order", func(t *testing.T) {
		c := newCluster(t)
		c.Next(t, Behaviour{Containers: map[string]Ending{"fourth": {Exit: 2, Message: "ERROR op=build_from_sql: permission denied for table worker_check\n"}}})
		o, err := c.RunCheckJob(ctx, job())
		require.NoError(t, err)
		assert.Empty(t, o.Problem)
		require.Len(t, o.Containers, 4)
		for i, name := range []string{"first", "second", "third", "fourth"} {
			got := o.Containers[i]
			assert.Equal(t, name, got.Name)
			assert.Equal(t, job().Containers[i].Image, got.Image)
			assert.True(t, got.Ended, "%s ended", name)
			assert.Empty(t, got.Waiting)
		}
		assert.Equal(t, int32(2), o.Containers[3].ExitCode)
		assert.Equal(t, "ERROR op=build_from_sql: permission denied for table worker_check\n", o.Containers[3].Message)
		assert.Zero(t, o.Containers[2].ExitCode)
		assert.Empty(t, c.Left(t), "the check Job is deleted once read")
	})
	t.Run("a container that cannot start is named with Kubernetes' reason", func(t *testing.T) {
		c := newCluster(t)
		c.Next(t, Behaviour{Containers: map[string]Ending{"third": {Waiting: "ErrImagePull: unauthorized"}}})
		start := time.Now()
		o, err := c.RunCheckJob(ctx, job())
		require.NoError(t, err)
		assert.Less(t, time.Since(start), 15*time.Second, "a container that cannot start ends the wait before the deadline")
		third, ok := o.Container("third")
		require.True(t, ok)
		assert.Contains(t, third.Waiting, "ErrImagePull")
		assert.Contains(t, third.Waiting, "unauthorized")
		assert.False(t, third.Ended)
		fourth, _ := o.Container("fourth")
		assert.True(t, fourth.Ended, "a main container beside one that cannot start still ends, and is read once it did")
		assert.Empty(t, c.Left(t))
	})
	t.Run("a pod that never starts is given up at the start timeout", func(t *testing.T) {
		c := newCluster(t)
		c.Next(t, Behaviour{NoPod: true})
		o, err := c.RunCheckJob(ctx, job())
		require.NoError(t, err)
		assert.Contains(t, o.Problem, "did not start a container within 3s")
		require.Len(t, o.Containers, 4, "every container is named, none ended")
		for _, got := range o.Containers {
			assert.False(t, got.Ended)
		}
		assert.Empty(t, c.Left(t))
	})
	t.Run("a check Job an earlier worker left is deleted", func(t *testing.T) {
		c := newCluster(t)
		c.Leave(t, "worker-check-left")
		require.Equal(t, []string{"worker-check-left"}, c.Left(t))
		require.NoError(t, c.DeleteCheckJobs(ctx))
		assert.Eventually(t, func() bool { return len(c.Left(t)) == 0 }, 10*time.Second, 50*time.Millisecond)
	})
}

// Fake is the check Jobs in memory: RunCheckJob answers each Job as the
// behaviour set for it says, at once, and records the recipe. It keeps
// RunContract (TestTheFakeKeepsTheContract).
type Fake struct {
	mu   sync.Mutex
	next []Behaviour
	// answer, when set, decides the behaviour of every Job with no behaviour
	// queued by Next.
	answer func(r recipe.Recipe) Behaviour
	ran    []recipe.Recipe
	left   []string
	// gate, while set, holds every RunCheckJob until it is closed.
	gate chan struct{}
}

var (
	_ ports.CheckJobs = (*Fake)(nil)
	_ Cluster         = (*Fake)(nil)
)

// NewFake returns a Fake whose Jobs all succeed until a test says otherwise.
func NewFake() *Fake { return &Fake{} }

// Answer makes every Job with no behaviour queued by Next behave as answer
// says for its recipe.
func (f *Fake) Answer(answer func(r recipe.Recipe) Behaviour) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

// Hold makes every RunCheckJob wait until the returned function is called,
// as Jobs that take long to run would: a test sees the checks while they run.
func (f *Fake) Hold() (release func()) {
	gate := make(chan struct{})
	f.mu.Lock()
	f.gate = gate
	f.mu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { close(gate) }) }
}

// Ran returns the recipes of the check Jobs run, in order.
func (f *Fake) Ran() []recipe.Recipe {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ran)
}

// Next implements Cluster.
func (f *Fake) Next(_ testing.TB, b Behaviour) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next = append(f.next, b)
}

// Leave implements Cluster.
func (f *Fake) Leave(_ testing.TB, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.left = append(f.left, name)
}

// Left implements Cluster.
func (f *Fake) Left(testing.TB) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.left)
}

// RunCheckJob implements ports.CheckJobs.
func (f *Fake) RunCheckJob(ctx context.Context, r recipe.Recipe) (checks.JobOutcome, error) {
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		return checks.JobOutcome{}, err
	}
	f.mu.Lock()
	f.ran = append(f.ran, r)
	var b Behaviour
	switch {
	case len(f.next) > 0:
		b, f.next = f.next[0], f.next[1:]
	case f.answer != nil:
		b = f.answer(r)
	}
	f.mu.Unlock()
	return Outcome(r, b), nil
}

// Outcome is how the check Job r ends when its pod behaves as b, as a
// cluster reports it once the Job ended: an init container that cannot start
// or fails keeps every container after it from running, while a main
// container that cannot start leaves the other main containers to end.
func Outcome(r recipe.Recipe, b Behaviour) checks.JobOutcome {
	var o checks.JobOutcome
	if b.NoPod {
		o.Problem = "did not start a container within " + (time.Duration(r.Job.StartTimeoutSeconds) * time.Second).String()
	}
	stopped := b.NoPod
	for _, c := range r.Containers {
		out := checks.ContainerOutcome{Name: c.Name, Image: c.Image}
		e := b.Containers[c.Name]
		switch {
		case stopped:
		case e.Waiting != "":
			out.Waiting = e.Waiting
			stopped = c.Init
		default:
			out.Ended, out.ExitCode, out.Message = true, e.Exit, e.Message
			if c.Init && e.Exit != 0 {
				stopped = true
			}
		}
		o.Containers = append(o.Containers, out)
	}
	return o
}

// DeleteCheckJobs implements ports.CheckJobs.
func (f *Fake) DeleteCheckJobs(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.left = nil
	return nil
}
