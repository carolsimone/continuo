package attempts_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/carolsimone/continuo/worker/service/ports/livenumberstest"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeJob is one Job of fakeJobs.
type fakeJob struct {
	held ports.HeldJob
	// live is what Kubernetes holds of the Job, which a live read shows, and
	// copied what the watch's copy holds of it, which Observe shows while it
	// holds the Job.
	live   attempt.Observation
	copied attempt.Observation
	// log is what the main container of each pod printed, and initLogs what
	// each init container printed, by its name: a read of the Job hands them
	// to the container logs the worker follows (fakeJobs.logs), and the stage
	// steps' logs to ReadLog.
	log      string
	initLogs map[string]string
	deleted  bool
	// deletedAt is when Kubernetes took the Job's deletion, as its
	// deletionTimestamp records it.
	deletedAt time.Time
	sealed    *attempt.Record
	storedAt  *time.Time
	// deletes counts the Delete calls, and judgedAtDelete whether the Job
	// carried a judgement the first time it was deleted.
	deletes        int
	judgedAtDelete bool
	// foreign is true for a Job the worker did not create, which carries no
	// worker label: the watch never holds it and List does not list it.
	// labels are its labels and deadline its active deadline.
	foreign  bool
	labels   map[string]string
	deadline time.Duration
	// adopted is true for a foreign Job the worker adopted (Adopt).
	adopted bool
}

// fakeJobs is a cluster of Jobs a test shapes by hand, with a watch whose copy
// of each Job a test can keep behind what Kubernetes holds (setLive).
type fakeJobs struct {
	mu        sync.Mutex
	jobs      map[string]*fakeJob
	taken     map[string]bool // names another attempt's Job holds
	createErr error
	creates   int
	// createDelay makes each Create take that long; savedButErr makes a
	// Create that fails save the Job first, as a call Kubernetes answered too
	// late does.
	createDelay time.Duration
	savedButErr bool
	changes     chan string
	// memoryLimit is the memory limit of the main container of every Job the
	// fake creates or holds, none when zero.
	memoryLimit int64
	// judgeErr makes every Judge fail; judges counts the calls.
	judgeErr error
	judges   int
	// judgeGate holds the next Judge call and sealGate the next Seal call
	// (holdNextJudge, holdNextSeal).
	judgeGate, sealGate *gate
	// podsOutliveDelete makes a deleted Job keep its pods, as Kubernetes does
	// while they terminate: the Job is deleting until the test shows its pods
	// finished.
	podsOutliveDelete bool
	// listed counts the List calls, and listErr makes each fail.
	listed  int
	listErr error
	// sealFailures is how many Seal calls fail before one passes.
	sealFailures int
	// adoptErr makes each Adopt fail.
	adoptErr error
	// logs are the container logs the worker follows, which a read of a Job
	// fills with what its containers printed and ends once it shows them
	// ended, as kubelet does; handed counts the bytes of each it was handed,
	// by pod and container.
	logs   *logfollowertest.Fake
	handed map[string]int
	// deleteHold, while set, holds each Delete until it is closed
	// (holdDeletes), as a delete that waits at the client's rate limit is held;
	// deleteStarts holds when each Delete started, in order.
	deleteHold   chan struct{}
	deleteStarts []time.Time
}

// holdDeletes holds every Delete from now on until the returned release is
// called, as a slow Kubernetes API would.
func (f *fakeJobs) holdDeletes() (release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	hold := make(chan struct{})
	f.deleteHold = hold
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			f.deleteHold = nil
			f.mu.Unlock()
			close(hold)
		})
	}
}

// deletesStarted returns when each Delete started, in order, for a test that
// waits until a delete is under way.
func (f *fakeJobs) deletesStarted() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.deleteStarts)
}

// addStored puts n Jobs in Kubernetes whose exit record was sealed and stored
// at storedAt, named <prefix>-<i>, as Jobs kept for the debugging window are.
func (f *fakeJobs) addStored(prefix string, n int, storedAt time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range n {
		name, att := fmt.Sprintf("%s-%d", prefix, i), fmt.Sprintf("%s-a-%d", prefix, i)
		rec := attempt.Record{Attempt: att, Intent: uint64(i + 1), Ending: pkgmodel.WorkerEndingNone}.Sealed()
		at := storedAt
		f.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name, Attempt: att, Intent: uint64(i + 1), CreatedAt: storedAt.Add(-time.Minute)},
			live: ended(0), copied: ended(0), sealed: &rec, storedAt: &at}
	}
}

// failAdopting makes Adopt fail with err until it is called with nil.
func (f *fakeJobs) failAdopting(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.adoptErr = err
}

// failListing makes List fail with err until it is called with nil.
func (f *fakeJobs) failListing(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = err
}

func newFakeJobs() *fakeJobs {
	return &fakeJobs{jobs: map[string]*fakeJob{}, taken: map[string]bool{}, changes: make(chan string, 64), logs: logfollowertest.New(),
		handed: map[string]int{}}
}

// newLimitedJobs is a cluster of Jobs whose main container may use
// jobstest.MemoryLimitBytes of memory.
func newLimitedJobs() *fakeJobs {
	f := newFakeJobs()
	f.memoryLimit = jobstest.MemoryLimitBytes
	return f
}

// printed names each pod of obs that has no name after the Job of the name,
// hands the container logs the worker follows what the Job's containers
// printed, and ends the log of each container obs shows ended. The caller
// holds f.mu.
func (f *fakeJobs) printed(name string, j *fakeJob, obs attempt.Observation) attempt.Observation {
	if len(obs.Pods) == 0 {
		return obs
	}
	pods := make([]attempt.Pod, len(obs.Pods))
	for i, p := range obs.Pods {
		if p.Name == "" {
			p.Name = fmt.Sprintf("%s-%d", name, i)
		}
		for _, c := range p.Inits {
			if c.Name != recipe.StageInContainer {
				f.print(p.Name, c, j.initLogs[c.Name])
			}
		}
		f.print(p.Name, p.Main, j.log)
		pods[i] = p
	}
	obs.Pods = pods
	return obs
}

// print hands the log of container c of pod what it printed past what it was
// handed before, and ends it once c ended.
func (f *fakeJobs) print(pod string, c attempt.Container, log string) {
	if c.Name == "" || c.StartedAt == nil {
		return
	}
	if have := f.handed[pod+"/"+c.Name]; len(log) > have {
		f.logs.Write(pod, c.Name, log[have:])
		f.handed[pod+"/"+c.Name] = len(log)
	}
	if c.Terminated {
		f.logs.Close(pod, c.Name)
	}
}

func (f *fakeJobs) Create(_ context.Context, att string, intent uint64, r recipe.Recipe, task *protocol.TaskAttempt, most pkgmodel.JobAmounts) (held ports.HeldJob, adopted bool, err error) {
	f.mu.Lock()
	delay := f.createDelay
	f.mu.Unlock()
	time.Sleep(delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	name := r.Job.Name
	if f.taken[name] {
		return ports.HeldJob{}, false, fmt.Errorf("%w: %s", ports.ErrNameTaken, name)
	}
	if f.createErr != nil && !f.savedButErr {
		return ports.HeldJob{}, false, f.createErr
	}
	if j, ok := f.jobs[name]; ok {
		if j.foreign {
			return ports.HeldJob{}, false, fmt.Errorf("%w: %s carries no worker label", ports.ErrNameTaken, name)
		}
		if j.held.Attempt != att {
			return ports.HeldJob{}, false, fmt.Errorf("%w: Job %s is attempt %s's", ports.ErrNameTaken, name, j.held.Attempt)
		}
		if f.createErr != nil {
			return ports.HeldJob{}, false, f.createErr
		}
		return j.held, true, nil
	}
	defer func() {
		if f.createErr != nil {
			err = f.createErr
		}
		f.delivered(name)
	}()
	// The Job notes its inputs and outputs, as the worker's Kubernetes adapter
	// notes them on the Job, so a worker that restarts reads them back.
	var inputs []recipe.File
	for _, in := range r.Inputs {
		inputs = append(inputs, recipe.File{ID: in.ID, Optional: in.Optional})
	}
	var outputs []recipe.File
	for _, out := range r.Outputs {
		outputs = append(outputs, recipe.File{ID: out.ID, Optional: out.Optional, StampName: out.StampName, Archive: out.Archive})
	}
	// The Job's memory is worked out as the adapter works it out, from a size
	// whose limit is memoryLimit.
	var size jobsize.Size
	if f.memoryLimit > 0 {
		size.MemoryLimit = &f.memoryLimit
	}
	sizes, limit := jobsize.Settings{Default: size}.UpTo(most), int64(0)
	if raised := sizes.Of(r.Job, "").MemoryLimit; raised != nil {
		limit = *raised
	}
	f.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name, Attempt: att, Run: r.Job.Labels[recipe.RunLabel], Task: task, Intent: intent, CreatedAt: time.Now(),
		Limits:           attempt.LimitsOf(r.Job),
		SizeKey:          sizes.KeyOf(r.Job),
		MemoryLimitBytes: limit,
		StopOnStartError: r.Job.StopOnStartError, Inputs: inputs, Outputs: outputs}, live: attempt.Observation{JobPresent: true}, copied: attempt.Observation{JobPresent: true}}
	return f.jobs[name].held, false, nil
}

// Observe returns the watch's copy of the Job, or what Kubernetes holds when
// the copy holds no Job of the name, as the adapter reads it live then.
func (f *fakeJobs) Observe(_ context.Context, name string) (attempt.Observation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[name]
	switch {
	case !ok:
		return attempt.Observation{}, nil
	case j.copied.JobPresent:
		return f.printed(name, j, j.copied), nil
	}
	return f.printed(name, j, j.live), nil
}

// ObserveLive returns what Kubernetes holds of the Job.
func (f *fakeJobs) ObserveLive(_ context.Context, name string) (attempt.Observation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[name]
	if !ok {
		return attempt.Observation{}, nil
	}
	return f.printed(name, j, j.live), nil
}

// gate holds one call before it notes anything, as a slow Kubernetes API would:
// held is closed once the call waits, and the call goes on once the test closes
// release.
type gate struct{ held, release chan struct{} }

// holdNextJudge holds the next Judge call, and holdNextSeal the next Seal call.
// Every other call goes straight on.
func (f *fakeJobs) holdNextJudge() (held, release chan struct{}) { return f.hold(&f.judgeGate) }

func (f *fakeJobs) holdNextSeal() (held, release chan struct{}) { return f.hold(&f.sealGate) }

func (f *fakeJobs) hold(next **gate) (held, release chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := &gate{held: make(chan struct{}), release: make(chan struct{})}
	*next = g
	return g.held, g.release
}

// passGate waits at the gate next holds, if any, and takes it away.
func (f *fakeJobs) passGate(next **gate) {
	f.mu.Lock()
	g := *next
	*next = nil
	f.mu.Unlock()
	if g != nil {
		close(g.held)
		<-g.release
	}
}

// Judge notes the judgement on the Job.
func (f *fakeJobs) Judge(_ context.Context, name string, judged attempt.Judged) error {
	f.passGate(&f.judgeGate)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.judges++
	if f.judgeErr != nil {
		return f.judgeErr
	}
	f.jobs[name].held.Judged = &judged
	return nil
}

// Delete deletes the Job: its pods and the Job are gone at once, or, with
// podsOutliveDelete, the Job is deleting and its pods stay. The watch
// delivers the change.
func (f *fakeJobs) Delete(_ context.Context, name string) error {
	f.mu.Lock()
	f.deleteStarts = append(f.deleteStarts, time.Now())
	hold := f.deleteHold
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	defer f.delivered(name)
	if j, ok := f.jobs[name]; ok {
		if j.deletes == 0 {
			j.deletedAt = time.Now()
			j.judgedAtDelete = j.held.Judged != nil
		}
		j.deletes++
		if f.podsOutliveDelete {
			j.live.JobDeleting, j.copied.JobDeleting = true, true
			return nil
		}
		j.deleted = true
		j.live, j.copied = attempt.Observation{}, attempt.Observation{}
	}
	return nil
}

// ReadLog opens the log the test set for container, a stage step's
// (setInitLog); the worker reads no other log this way.
func (f *fakeJobs) ReadLog(_ context.Context, name, container string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return io.NopCloser(strings.NewReader(f.jobs[name].initLogs[container])), nil
}

// setInitLog sets what the Job's init container printed.
func (f *fakeJobs) setInitLog(name, container, log string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.jobs[name].initLogs == nil {
		f.jobs[name].initLogs = map[string]string{}
	}
	f.jobs[name].initLogs[container] = log
}

// failSealing makes the next n Seal calls fail.
func (f *fakeJobs) failSealing(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sealFailures = n
}

func (f *fakeJobs) Seal(_ context.Context, name string, rec attempt.Record) error {
	f.passGate(&f.sealGate)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sealFailures > 0 {
		f.sealFailures--
		return errors.New("Kubernetes refused the note")
	}
	f.jobs[name].sealed = &rec
	return nil
}

func (f *fakeJobs) MarkStored(_ context.Context, name string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[name].storedAt = &at
	return nil
}

func (f *fakeJobs) List(context.Context) ([]ports.HeldJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listed++
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []ports.HeldJob
	for _, j := range f.jobs {
		if j.deleted || j.foreign {
			continue
		}
		h := j.held
		h.Sealed, h.StoredAt = j.sealed, j.storedAt
		out = append(out, h)
	}
	return out, nil
}

func (f *fakeJobs) Changes() <-chan string { return f.changes }

// delivered tells the worker that the watch delivered a change of the Job of
// the name, or drops the change when the queue is full, as the adapter does.
func (f *fakeJobs) delivered(name string) {
	select {
	case f.changes <- name:
	default:
	}
}

// set changes what the Job shows; the watch copies the change and tells the
// worker.
func (f *fakeJobs) set(name string, obs attempt.Observation, log string) {
	f.mu.Lock()
	f.jobs[name].live, f.jobs[name].copied, f.jobs[name].log = obs, obs, log
	f.mu.Unlock()
	f.changes <- name
}

// setQuietly changes what the Job shows; the watch copies the change but
// does not tell the worker, as when the queue of changes is full, so it
// learns of it at its next check or when it looks.
func (f *fakeJobs) setQuietly(name string, obs attempt.Observation) {
	f.mu.Lock()
	f.jobs[name].live, f.jobs[name].copied = obs, obs
	f.mu.Unlock()
}

// setLive changes what Kubernetes holds of the Job before the watch
// delivered the change: a live read shows obs, the watch's copy does not.
func (f *fakeJobs) setLive(name string, obs attempt.Observation) {
	f.mu.Lock()
	f.jobs[name].live = obs
	f.mu.Unlock()
}

// setCopy changes what the watch's copy holds of the Job and tells the
// worker, while what Kubernetes holds stays as setLive left it: the copy
// shows only part of a change, as when the Job's change arrived before its
// pod's.
func (f *fakeJobs) setCopy(name string, copied attempt.Observation) {
	f.mu.Lock()
	f.jobs[name].copied = copied
	f.mu.Unlock()
	f.changes <- name
}

// AddPod gives the Job its pod, which waits for a machine (jobstest.Cluster).
func (f *fakeJobs) AddPod(_ testing.TB, name string) { f.set(name, waiting(), "") }

// FindNoMachine writes on the Job's pod why no machine can take it
// (jobstest.Cluster).
func (f *fakeJobs) FindNoMachine(_ testing.TB, name, why string) {
	obs := f.job(name).live
	obs.Pods = slices.Clone(obs.Pods)
	for i := range obs.Pods {
		obs.Pods[i].NoMachineReason = why
	}
	f.set(name, obs, "")
}

// GiveMachine gives the Job's pod the machine, since now (jobstest.Cluster).
func (f *fakeJobs) GiveMachine(_ testing.TB, name, machine string) {
	f.set(name, onMachine(f.job(name).live, machine, time.Now()), "")
}

// StartMain gives the Job a pod whose main container runs (jobstest.Cluster).
func (f *fakeJobs) StartMain(_ testing.TB, name string) { f.set(name, running(time.Now()), "") }

// EndMain makes the Job's main container exit with exit code 0, its pod
// succeed and the Job complete (jobstest.Cluster).
func (f *fakeJobs) EndMain(_ testing.TB, name string) { f.set(name, ended(0), "") }

// HoldUnwatched puts a Job of the name with one pod in Kubernetes that the
// watch's copy never holds (jobstest.Cluster).
func (f *fakeJobs) HoldUnwatched(_ testing.TB, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name}, foreign: true, live: attempt.Observation{JobPresent: true,
		Pods: []attempt.Pod{{Name: name + "-1", Phase: "Pending", Main: attempt.Container{Name: "main"}}}}}
}

// HoldEarlier puts a Job of the name in Kubernetes, with one pod whose main
// container runs, that carries labels and no worker label and whose active
// deadline is deadline, as an execution-controller of an earlier version
// created it (jobstest.AdoptCluster).
func (f *fakeJobs) HoldEarlier(_ testing.TB, name string, labels map[string]string, deadline time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name, CreatedAt: time.Now().Add(-time.Minute), MemoryLimitBytes: f.memoryLimit}, foreign: true,
		labels: labels, deadline: deadline, live: running(time.Now().Add(-30 * time.Second))}
}

// Adopt adopts a foreign Job of the name that carries every label job names
// and has a deadline, as the adapter does: from then on List lists it, and
// Observe reads it live, since its pods carry no worker label. A Job it
// adopted for the attempt already is adopted again, with its notes.
func (f *fakeJobs) Adopt(_ context.Context, att string, intent uint64, job protocol.AdoptableJob) (ports.HeldJob, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.adoptErr != nil {
		return ports.HeldJob{}, false, f.adoptErr
	}
	j, ok := f.jobs[job.Name]
	if ok && !j.deleted && j.adopted && j.held.Attempt == att {
		return j.held, true, nil
	}
	if !ok || j.deleted || !j.foreign || j.deadline <= 0 {
		return ports.HeldJob{}, false, nil
	}
	for k, v := range job.Labels {
		if j.labels[k] != v {
			return ports.HeldJob{}, false, nil
		}
	}
	j.foreign, j.adopted = false, true
	j.held = ports.HeldJob{Name: job.Name, Attempt: att, Run: j.labels[recipe.RunLabel], Intent: intent, CreatedAt: j.held.CreatedAt,
		MemoryLimitBytes: j.held.MemoryLimitBytes, Limits: attempt.Limits{Start: j.deadline, Deadline: j.deadline}, StopOnStartError: true}
	return j.held, true, nil
}

// holds reports whether Kubernetes holds a Job of the name.
func (f *fakeJobs) holds(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[name]
	return ok && !j.deleted
}

func (f *fakeJobs) job(name string) fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j, ok := f.jobs[name]; ok {
		return *j
	}
	return fakeJob{}
}

// fakeFiles stores every log it is handed.
type fakeFiles struct {
	mu   sync.Mutex
	logs map[string]string
	// failing makes every delivery fail, as while the log store is down, and
	// failures makes that many fail after reading the whole log, as a
	// delivery that breaks off does.
	failing  bool
	failures int
}

func (f *fakeFiles) DeliverLog(ctx context.Context, att string, log io.Reader) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if f.failing {
		return "", "", errors.New("the log store cannot be reached")
	}
	data, err := io.ReadAll(log)
	if err != nil {
		return "", "", err
	}
	if f.failures > 0 {
		f.failures--
		return "", "", errors.New("the connection broke off before the log was stored")
	}
	f.logs[att] = string(data)
	return "logs/" + att + ".log", "", nil
}

// fakeOutputs holds every output until it is released, answers each held
// one stored and every other one missing, missing too once its context
// ended, and records what it was asked.
type fakeOutputs struct {
	mu       sync.Mutex
	asked    []recipe.File
	printed  []attempt.FileEnd
	released []string
}

func (f *fakeOutputs) Store(ctx context.Context, att string, outputs []recipe.File, printed []attempt.FileEnd) []attempt.FileEnd {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked, f.printed = outputs, printed
	ends := make([]attempt.FileEnd, 0, len(outputs))
	for _, o := range outputs {
		if ctx.Err() != nil {
			ends = append(ends, attempt.FileEnd{File: o.ID, Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "it could not be stored in time"})
			continue
		}
		if slices.Contains(f.released, att) {
			ends = append(ends, attempt.FileEnd{File: o.ID, Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "released"})
			continue
		}
		ends = append(ends, attempt.FileEnd{File: o.ID, Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://continuo/" + att + "/" + o.ID})
	}
	return ends
}

func (f *fakeOutputs) Release(att string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, att)
	return nil
}

type rig struct {
	owner *attempts.Owner
	jobs  *fakeJobs
	files *fakeFiles
	// record is the owner's local record (WithRecord).
	record *logLines
	// policy is the customer's policy file the owner reads (WithPolicy),
	// which starts as testPolicy.
	policy *policytest.Fake
	// live is what the owner hands the live output (owner_live_output_test.go).
	live *fakeLiveOutput
	// numbers are the live numbers the owner tells (owner_live_numbers_test.go).
	numbers *livenumberstest.Fake
	// stop stops the owner, as the worker's stop does.
	stop context.CancelFunc
}

// testPolicy is the customer's policy file of these tests: the logins and
// the CSV source go to the team image prefix acme and continuo's own
// repositories, to run dbt and continuo-runtime.
func testPolicy() policy.File {
	entries := []policy.Entry{
		{Image: "acme", Commands: [][]string{{"dbt"}, {"continuo-runtime"}}},
		{Image: "ghcr.io/carolsimone", Commands: [][]string{{"dbt"}, {"continuo-runtime"}}},
	}
	f, err := policy.New(map[string][]policy.Entry{"warehouse": entries, "warehouse_verify": entries, "csv_source": entries})
	if err != nil {
		panic(err)
	}
	return f
}

// continuoDbtImage is the tests' continuo-dbt image, whose mask-setup step
// copies mask into the pod.
const continuoDbtImage = "ghcr.io/carolsimone/continuo-dbt@" + teamDigest

// testRules are the worker's rules as the chart sets them for these tests'
// images: the team image prefix acme and continuo's own repositories, the
// tests' continuo-dbt image, the longest deadline continuo writes, and the
// project sales's own login and CSV source, with no verify login.
var testRules = rules.Rules{ContinuoDbt: continuoDbtImage, AllowedImages: []string{"acme", "ghcr.io/carolsimone"}, MaxDeadlineSeconds: 698400,
	SecretRoles: secretroles.Map{"sales": {Roles: map[pkgmodel.SecretRole]secretroles.Mapping{
		pkgmodel.SecretRoleWarehouse: {Secret: "warehouse-sales"},
		pkgmodel.SecretRoleCSVSource: {Secret: "job-s3", Keys: []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"}}},
	}}}}

// teamDigest is the digest the tests' team image is named by.
const teamDigest = "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"

// logLines is a log of the owner, one JSON object per line, which a test
// reads back while the owner writes it.
type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// events returns each line that names an event, in the order written.
func (l *logLines) events() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(l.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["event"] != nil {
			out = append(out, m)
		}
	}
	return out
}

// named returns the lines whose event is event, in the order written.
func (l *logLines) named(event string) []map[string]any {
	var out []map[string]any
	for _, e := range l.events() {
		if e["event"] == event {
			out = append(out, e)
		}
	}
	return out
}

func start(t *testing.T, jobs *fakeJobs) rig {
	t.Helper()
	return startWith(t, jobs, attempts.Config{})
}

// startWith starts an owner whose clocks are the test's, with cfg's settings
// where it sets any: a zero field keeps the test's value.
func startWith(t *testing.T, jobs *fakeJobs, cfg attempts.Config, opts ...attempts.Option) rig {
	t.Helper()
	return startWithOutputs(t, jobs, cfg, nil, opts...)
}

// startWithOutputs is startWith with the owner handing outputs over through
// outputs. The owner follows testRules and reads the rig's policy file,
// holding testPolicy, unless opts set others, and
// writes its local record, as JSON, to the rig's record. Once the test ends,
// it fails if a line of the record went to the owner's own log instead.
func startWithOutputs(t *testing.T, jobs *fakeJobs, cfg attempts.Config, outputs ports.Outputs, opts ...attempts.Option) rig {
	t.Helper()
	files := &fakeFiles{logs: map[string]string{}}
	base := attempts.Config{Check: 10 * time.Millisecond, Resend: time.Hour, JobTTL: 50 * time.Millisecond,
		Cleanup: 10 * time.Millisecond, CreateBackoff: time.Millisecond, StoreWait: 200 * time.Millisecond,
		StopPoll: 5 * time.Millisecond, StopWarn: 5 * time.Second}
	set := func(d *time.Duration, v time.Duration) {
		if v > 0 {
			*d = v
		}
	}
	set(&base.Check, cfg.Check)
	set(&base.Resend, cfg.Resend)
	set(&base.JobTTL, cfg.JobTTL)
	set(&base.Cleanup, cfg.Cleanup)
	set(&base.CreateBackoff, cfg.CreateBackoff)
	set(&base.StoreWait, cfg.StoreWait)
	set(&base.DeadlineGrace, cfg.DeadlineGrace)
	set(&base.StopWarn, cfg.StopWarn)
	set(&base.StopPoll, cfg.StopPoll)
	set(&base.FirstChecksWait, cfg.FirstChecksWait)
	set(&base.StartByMargin, cfg.StartByMargin)
	if cfg.CreateTries > 0 {
		base.CreateTries = cfg.CreateTries
	}
	if cfg.CleanupRate > 0 {
		base.CleanupRate = cfg.CleanupRate
	}
	file := holdingTestPolicy()
	logs, record := &logLines{}, &logLines{}
	ctx, cancel := context.WithCancel(context.Background())
	copies := newCopies(ctx, jobs, logbuckettest.NewFake())
	o := attempts.New(base, jobs, slog.New(slog.NewJSONHandler(logs, nil)), append([]attempts.Option{
		attempts.WithRules(testRules), attempts.WithPolicy(file), attempts.WithRecord(slog.New(slog.NewJSONHandler(record, nil))),
		attempts.WithLogCopies(copies)}, opts...)...)
	t.Cleanup(cancel)
	t.Cleanup(func() { assert.Empty(t, logs.events(), "every line with an event is the local record's") })
	require.NoError(t, o.Restore(ctx))
	live, numbers := newFakeLiveOutput(), livenumberstest.NewFake()
	go o.Run(ctx, files, outputs, live, numbers)
	return rig{owner: o, jobs: jobs, files: files, record: record, policy: file, live: live, numbers: numbers, stop: cancel}
}

// newCopies returns the worker's bucket logs service over the container logs
// jobs's reads print, bucket and the worker's file folder in memory, running
// until ctx ends.
func newCopies(ctx context.Context, jobs *fakeJobs, bucket ports.LogBucket) *bucketlogs.Service {
	copies := bucketlogs.New(bucketlogs.Config{EndWait: 10 * time.Millisecond, RetryWait: 10 * time.Millisecond, CheckEvery: 10 * time.Millisecond},
		jobs.logs, bucket, spooltest.NewFake(), spooltest.NewFake(), slog.New(slog.DiscardHandler))
	go copies.Run(ctx)
	return copies
}

func run(number uint64, att, name string) protocol.Intent {
	return protocol.Intent{Number: number, Epoch: 1, Run: &protocol.Run{Attempt: att, StartBy: time.Now().Add(time.Minute),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: name, Kind: recipe.KindTask, Project: "sales",
			Labels: map[string]string{"app": "dbt-job"}, StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true},
			Scratch: []string{"continuo-bin"},
			Containers: []recipe.Container{
				{Name: recipe.MaskSetupContainer, Init: true, Image: continuoDbtImage, Profile: recipe.ProfileNonroot,
					Command: []string{"/mask", "install", "/continuo-bin"}, Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}},
				{Name: "dbt-job", Image: "acme/sales@" + teamDigest, Profile: recipe.ProfileBase,
					Command: []string{"/continuo-bin/mask", "--", "dbt", "run"},
					Roles:   []recipe.Role{{Name: pkgmodel.SecretRoleWarehouse}},
					Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}}}}}}
}

// mainOf is r's main container, its last.
func mainOf(r *recipe.Recipe) *recipe.Container { return &r.Containers[len(r.Containers)-1] }

// messageWait bounds the wait for the owner's next message, and only a failing test
// takes that long. The owner of TestARestartedWorkerEndsSixLoudJobs reads 60 MB of
// logs before its first message, about 4 s of one processor, and on a CI runner the
// tests of other packages take processors too.
const messageWait = 30 * time.Second

// next returns the next message the owner hands the connector.
func (r rig) next(t *testing.T) protocol.Outgoing {
	t.Helper()
	select {
	case m := <-r.owner.Out():
		return m
	case <-time.After(messageWait):
		t.Fatal("the owner sent nothing")
		return protocol.Outgoing{}
	}
}

// nextExit skips progress until an exit record arrives.
func (r rig) nextExit(t *testing.T) protocol.Exit {
	t.Helper()
	for {
		if m := r.next(t); m.Exit != nil {
			return *m.Exit
		}
	}
}

// exitsOf returns the exit records among msgs.
func exitsOf(msgs []protocol.Outgoing) []attempt.Record {
	var out []attempt.Record
	for _, m := range msgs {
		if m.Exit != nil {
			out = append(out, m.Exit.Record)
		}
	}
	return out
}

// clockAhead is what the worker measures of a clock that is ahead of the
// database's by d, or behind it when d is negative, over a network that takes
// no time.
func clockAhead(d time.Duration) clock.Exchange {
	now := time.Now()
	return clock.Exchange{WorkerSent: now.Add(d), ServerReceived: now, ServerSent: now, WorkerReceived: now.Add(d)}
}

// waiting is a Job whose pod waits for a machine.
func waiting() attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending", Main: attempt.Container{Name: "dbt-job"}}}}
}

// onMachine is obs with its pods on the machine since at, which Kubernetes gives
// in whole seconds.
func onMachine(obs attempt.Observation, machine string, at time.Time) attempt.Observation {
	obs.Pods = slices.Clone(obs.Pods)
	for i := range obs.Pods {
		obs.Pods[i].MachineName, obs.Pods[i].HasMachineAt, obs.Pods[i].ScheduledAt = machine, at, at.Truncate(time.Second)
		obs.Pods[i].NoMachineReason = ""
	}
	return obs
}

func ended(exit int32) attempt.Observation {
	at := time.Now()
	return attempt.Observation{JobPresent: true, JobFailed: exit != 0, JobSucceeded: exit == 0, Pods: []attempt.Pod{{
		Phase: map[bool]string{true: attempt.PhaseSucceeded, false: attempt.PhaseFailed}[exit == 0],
		Main:  attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: exit, FinishedAt: &at}}}}
}

// A Run creates its Job and is reported accepted with "done up to"; a Run
// sent again is skipped.
func TestARunCreatesItsJobAndIsAccepted(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(7, "a-1", "job-1")))

	m := r.next(t)
	require.NotNil(t, m.Progress)
	assert.Equal(t, protocol.Progress{Attempt: "a-1", AcceptedIntent: 7, DoneUpTo: 7}, *m.Progress)
	assert.Equal(t, uint64(7), r.owner.DoneUpTo())

	require.NoError(t, r.owner.Take(context.Background(), run(7, "a-1", "job-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(8, "a-2", "job-2")))
	assert.Equal(t, uint64(8), r.next(t).Progress.AcceptedIntent, "the repeated Run was skipped")
	assert.Equal(t, 2, r.jobs.creates)
}

// A Job that ends is followed to its end: its main container's start is
// reported, its log delivered, and its exit record sealed on the Job before
// it is sent; once stored, the Job is deleted after the debugging window.
func TestAnAttemptIsFollowedToItsSealedRecord(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	at := time.Now()
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Running",
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at}}}}, "")
	running := r.next(t)
	require.NotNil(t, running.Progress)
	require.NotNil(t, running.Progress.Running)
	assert.Equal(t, "dbt-job", running.Progress.Running.Container)
	assert.True(t, running.Progress.Running.Main)

	log := strings.Repeat("| 1 | 2 |\n", 30) + "Database Error: division by zero"
	r.jobs.set("job-1", ended(1), log)
	rec := r.nextExit(t)

	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
	assert.Equal(t, uint64(1), rec.Intent)
	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	assert.Equal(t, strings.Repeat("| 1 | 2 |\n", 5)+"… 25 more rows like these were cut\nDatabase Error: division by zero", r.files.logs["a-1"],
		"the failed-log copy is delivered, its row dump cut")
	assert.Contains(t, rec.LastLines, "more rows like these were cut")
	assert.Contains(t, rec.LastLines, "Database Error: division by zero")
	require.NotNil(t, r.jobs.job("job-1").sealed, "sealed before it was sent")
	assert.Equal(t, rec.Digest, r.jobs.job("job-1").sealed.Digest)

	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: rec.Digest})
	require.Eventually(t, func() bool { return r.jobs.job("job-1").deleted }, 5*time.Second, 10*time.Millisecond,
		"deleted once the debugging window passed")
}

// An attempt whose pod succeeded is finished at once, before the Job
// controller sets the Job's Complete condition, and its record says so: the
// Job reported no success yet. One whose pod failed waits for the Job's own
// condition, which says whether the Job's deadline ended it.
func TestAnAttemptEndsOnceItsPodSucceeded(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	succeeded := ended(0)
	succeeded.JobSucceeded = false
	r.jobs.set("job-1", succeeded, "1 of 1 OK")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
	assert.False(t, rec.JobSucceeded, "the Job's Complete condition is not set yet")
	require.Len(t, rec.Containers, 1)
	assert.Equal(t, int32(0), rec.Containers[0].ExitCode)

	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	r.next(t)
	killed := ended(143)
	killed.JobFailed = false
	r.jobs.set("job-2", killed, "")
	require.NotNil(t, r.next(t).Progress.Running, "the main container's start is reported")
	r.nothingFor(t, 100*time.Millisecond)
	killed.JobFailed, killed.JobFailureReason = true, "DeadlineExceeded"
	r.jobs.set("job-2", killed, "")
	assert.Equal(t, pkgmodel.WorkerEndingDeadlineExceeded, r.nextExit(t).Ending)
}

// endedAfterInit is a Job whose pod ran the init container init, which
// exited initExit, and then, when initExit is 0, its main container, which
// exited 0.
func endedAfterInit(init string, initExit int32) attempt.Observation {
	at := time.Now()
	obs := ended(0)
	obs.Pods[0].Inits = []attempt.Container{{Name: init, StartedAt: &at, Terminated: true, ExitCode: initExit, FinishedAt: &at}}
	if initExit != 0 {
		obs.JobFailed, obs.JobSucceeded = true, false
		obs.Pods[0].Phase = attempt.PhaseFailed
		obs.Pods[0].Main = attempt.Container{Name: "dbt-job", WaitingReason: "PodInitializing"}
	}
	return obs
}

// The result block an init container printed travels on that container's
// end in the exit record, apart from the main container's, which stays the
// record's own: a check that stopped the pod before the main container ran,
// and one that let it run.
func TestTheResultBlockOfAnInitContainerTravelsOnItsEnd(t *testing.T) {
	block := `{"op": "dependents_check", "status": "failed", "reason": "unowned_dependents"}`
	initLog := "checking dependents\n" + validationresult.SentinelBegin + "\n" + block + "\n" + validationresult.SentinelEnd + "\nbye"
	for name, c := range map[string]struct {
		initExit  int32
		mainLog   string
		mainBlock string
	}{
		"the check stopped the pod": {initExit: 1},
		"the check let the pod run": {mainLog: validationresult.SentinelBegin + "\n{\"op\": \"main\"}\n" + validationresult.SentinelEnd,
			mainBlock: `{"op": "main"}`},
	} {
		t.Run(name, func(t *testing.T) {
			r := start(t, newFakeJobs())
			require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
			r.next(t)
			r.jobs.setInitLog("job-1", "dependents-check", initLog)
			r.jobs.set("job-1", endedAfterInit("dependents-check", c.initExit), c.mainLog)
			rec := r.nextExit(t)

			require.Len(t, rec.Containers, 2)
			assert.Equal(t, "dependents-check", rec.Containers[0].Name)
			assert.Equal(t, block, rec.Containers[0].ResultBlock)
			assert.Empty(t, rec.Containers[1].ResultBlock, "the main container's block is the record's")
			assert.Equal(t, c.mainBlock, rec.ResultBlock)
			assert.Equal(t, rec.Digest, r.jobs.job("job-1").sealed.Sealed().Digest)
		})
	}
}

// A Job that cannot start is deleted at once, and its attempt ends with the
// word for why.
func TestAStartErrorDeletesTheJob(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		Main: attempt.Container{Name: "dbt-job", WaitingReason: "ErrImagePull", WaitingMessage: "denied"}}}}, "")

	rec := r.nextExit(t)
	assert.True(t, r.jobs.job("job-1").deleted)
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, rec.Ending)
	assert.Equal(t, "ErrImagePull: denied", rec.PlatformText)
}

// A name another attempt's Job holds gets no Job; the record carries "done
// up to", which stays below that Run until execution-controller stored it.
func TestANameTakenIsAnsweredWithoutAJob(t *testing.T) {
	jobs := newFakeJobs()
	jobs.taken["job-1"] = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNameTaken, rec.Ending)
	assert.Equal(t, uint64(3), rec.DoneUpTo)
	assert.Equal(t, uint64(2), r.owner.DoneUpTo(), "held below the unstored record")

	again := exitsOf(r.owner.Snapshot())
	require.Len(t, again, 1)
	assert.Equal(t, rec.Digest, again[0].Digest, "listed in the snapshot until stored")
	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: rec.Digest})
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 3 }, time.Second, 5*time.Millisecond)
}

// A recipe the worker cannot follow is refused; a Job Kubernetes refuses on
// every try is a failed launch.
func TestARunWithoutAJobIsRefusedOrFailsToLaunch(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	bad := run(1, "a-1", "job-1")
	bad.Run.Recipe.Version = 9
	require.NoError(t, r.owner.Take(context.Background(), bad))
	refused := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, refused.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalRecipeUnsupported, refused.Refusal)
	assert.Contains(t, refused.PlatformText, "recipe version 9")

	jobs.mu.Lock()
	jobs.createErr = errors.New("the API server is down")
	jobs.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	failed := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingLaunchFailed, failed.Ending)
	assert.Contains(t, failed.PlatformText, "the API server is down")
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	assert.Equal(t, 3, jobs.creates, "three tries; the refused recipe made none")
}

// A restarted worker finds its Jobs by their notes: a sealed record not yet
// stored is in its snapshot, and a Job still running is followed.
func TestARestartedWorkerFindsItsJobs(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-1", Intent: 1, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now()},
		live: ended(0), sealed: &sealed}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	r := start(t, jobs)

	r.owner.Welcomed(2)
	listed := exitsOf(r.owner.Snapshot())
	require.Len(t, listed, 1)
	assert.Equal(t, sealed.Digest, listed[0].Digest)
	jobs.set("job-2", ended(0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, "a-2", rec.Attempt)
	assert.True(t, rec.JobSucceeded)
}

// An adopted Job's start timeout counts from when the Job was created, not
// from when the worker adopted it: a Run sent again gives the pod no more
// time.
func TestAnAdoptedJobsStartTimeoutCountsFromItsCreation(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1,
		CreatedAt: time.Now().Add(-20 * time.Minute)}, live: attempt.Observation{JobPresent: true}, deleted: true}
	r := start(t, jobs)
	jobs.mu.Lock()
	jobs.jobs["job-1"].deleted = false
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, rec.Ending, "15 minutes passed since the Job was created")
}

// A Run the worker refused, whose record execution-controller never stored,
// is sent again after a restart of the worker, which has forgotten it, and
// is refused again with the same answer.
func TestARefusalNeverStoredIsRefusedAgain(t *testing.T) {
	bad := run(4, "a-1", "job-1")
	bad.Run.Recipe.Version = 9
	first := start(t, newFakeJobs())
	require.NoError(t, first.owner.Take(context.Background(), bad))
	refused := first.nextExit(t)
	assert.Equal(t, uint64(3), first.owner.DoneUpTo(), "the unstored refusal holds done up to below it")

	restarted := start(t, newFakeJobs())
	restarted.owner.Welcomed(3)
	require.NoError(t, restarted.owner.Take(context.Background(), bad))
	again := restarted.nextExit(t)
	assert.Equal(t, refused.Ending, again.Ending)
	assert.Equal(t, refused.Refusal, again.Refusal)
	assert.Equal(t, refused.PlatformText, again.PlatformText)
	assert.Equal(t, uint64(4), again.DoneUpTo)
}

// The stage-in step's log says what became of each input, and the record
// carries it.
func TestTheRecordSaysWhatBecameOfEachInput(t *testing.T) {
	r := start(t, newFakeJobs())
	in := run(1, "a-1", "job-1")
	in.Run.Recipe.Scratch = append(in.Run.Recipe.Scratch, "parse-cache")
	in.Run.Recipe.Inputs = []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true}}
	require.NoError(t, r.owner.Take(context.Background(), in))
	r.next(t)
	staged := attempt.FileEnd{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}
	r.jobs.setInitLog("job-1", recipe.StageInContainer, attempt.StageLine(staged))
	r.jobs.set("job-1", endedAfterInit(recipe.StageInContainer, 0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, []attempt.FileEnd{staged}, rec.Files)
	assert.Equal(t, rec.Digest, r.jobs.job("job-1").sealed.Sealed().Digest)
}

// endedWithStageOut is a Job whose recipe's main container exited 0 and
// whose stage-out step then ran, when stageOutRan.
func endedWithStageOut(stageOutRan bool) attempt.Observation {
	at := time.Now()
	obs := ended(0)
	step := attempt.Container{Name: recipe.StageOutContainer}
	if stageOutRan {
		step = attempt.Container{Name: recipe.StageOutContainer, StartedAt: &at, Terminated: true, FinishedAt: &at}
	} else {
		obs.Pods[0].Main.ExitCode, obs.JobSucceeded, obs.JobFailed = 1, false, true
		obs.Pods[0].Phase = attempt.PhaseFailed
	}
	obs.Pods[0].StageOut = &step
	return obs
}

// An attempt whose recipe has outputs hands them over before its record is
// sealed, telling ports.Outputs what the stage-out step printed, and the
// record says what became of each one; when the recipe's containers did not
// all succeed, the stage-out step did not run and says so.
func TestTheRecordWaitsForTheOutputsAndSaysWhatBecameOfThem(t *testing.T) {
	outputs := []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}},
		{ID: "extras", Scratch: "out", Name: "extras.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/extras.json"}}}
	for name, ran := range map[string]bool{"the stage-out step ran": true, "it did not run": false} {
		t.Run(name, func(t *testing.T) {
			stored := &fakeOutputs{}
			r := startWithOutputs(t, newFakeJobs(), attempts.Config{}, stored)
			in := run(1, "a-1", "job-1")
			in.Run.Recipe.Scratch = append(in.Run.Recipe.Scratch, "out")
			in.Run.Recipe.Outputs = outputs
			require.NoError(t, r.owner.Take(context.Background(), in))
			r.next(t)
			said := attempt.FileEnd{File: "extras", Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "the containers did not write /stage/out/extras.json"}
			r.jobs.setInitLog("job-1", recipe.StageOutContainer, "stage-out: handed manifest to the worker\n"+attempt.StageLine(said))
			r.jobs.set("job-1", endedWithStageOut(ran), "done")
			rec := r.nextExit(t)

			stored.mu.Lock()
			defer stored.mu.Unlock()
			assert.Equal(t, outputs, stored.asked)
			if ran {
				assert.Equal(t, []attempt.FileEnd{said}, stored.printed)
			} else {
				require.Len(t, stored.printed, 2)
				assert.Contains(t, stored.printed[0].Detail, "the stage-out step did not run")
			}
			require.Len(t, rec.Files, 2)
			assert.Equal(t, "s3://continuo/a-1/manifest", rec.Files[0].Location)
		})
	}
}

// A restarted worker reads a Job's outputs from its notes, and with no way
// to hand them over, the record says each one is missing.
func TestARestartedWorkerKnowsTheOutputsOfAJob(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}, Outputs: []recipe.File{{ID: "manifest"}}}, live: endedWithStageOut(true)}
	r := start(t, jobs)
	rec := r.nextExit(t)
	require.Len(t, rec.Files, 1)
	assert.Equal(t, attempt.FileEnd{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateMissing,
		Detail: "this worker hands over no outputs"}, rec.Files[0])
}

// The outputs an attempt's stage-out step handed over are released only once
// its exit record is sealed: a record that could not be sealed at first is
// built again with every output still stored.
func TestOutputsAreReleasedOnlyOnceTheRecordIsSealed(t *testing.T) {
	stored := &fakeOutputs{}
	jobs := newFakeJobs()
	r := startWithOutputs(t, jobs, attempts.Config{}, stored)
	in := run(1, "a-1", "job-1")
	in.Run.Recipe.Scratch = append(in.Run.Recipe.Scratch, "out")
	in.Run.Recipe.Outputs = []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}}}
	require.NoError(t, r.owner.Take(context.Background(), in))
	r.next(t)
	jobs.failSealing(1)
	r.jobs.set("job-1", endedWithStageOut(true), "done")
	rec := r.nextExit(t)

	require.Len(t, rec.Files, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateStored, rec.Files[0].State, "the second try still finds the output")
	stored.mu.Lock()
	defer stored.mu.Unlock()
	assert.Equal(t, []string{"a-1"}, stored.released, "released once, after the record was sealed")
}

// A log that cannot be stored does not use up the outputs' time: both are
// handed over side by side within StoreWait, so the outputs are stored and
// the record goes without the log.
func TestAFailingLogLeavesTheOutputsTheirTime(t *testing.T) {
	stored := &fakeOutputs{}
	r := startWithOutputs(t, newFakeJobs(), attempts.Config{StoreWait: 300 * time.Millisecond}, stored)
	r.files.mu.Lock()
	r.files.failing = true
	r.files.mu.Unlock()
	in := run(1, "a-1", "job-1")
	in.Run.Recipe.Scratch = append(in.Run.Recipe.Scratch, "out")
	in.Run.Recipe.Outputs = []recipe.File{{ID: "manifest", Scratch: "out", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}}}
	require.NoError(t, r.owner.Take(context.Background(), in))
	r.next(t)
	r.jobs.set("job-1", endedWithStageOut(true), "done")
	rec := r.nextExit(t)
	assert.Empty(t, rec.LogLocation, "the log could not be stored")
	require.Len(t, rec.Files, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateStored, rec.Files[0].State)
}

// An attempt whose init container failed, so that its main container never
// ran, delivers the log of that init container as the attempt's log, and its
// last lines are that container's: a compile whose dbt compile failed
// carries dbt's error, not an empty log.
func TestAnAttemptWhoseInitContainerFailedDeliversThatContainersLog(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	at := time.Now()
	failed := attempt.Observation{JobPresent: true, JobFailed: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Inits: []attempt.Container{
			{Name: "extras-script", StartedAt: &at, Terminated: true, FinishedAt: &at},
			{Name: "compile", StartedAt: &at, Terminated: true, ExitCode: 2, FinishedAt: &at},
		},
		Main: attempt.Container{Name: "compile-extras"}}}}
	r.jobs.setInitLog("job-1", "extras-script", "copied the compile extras script")
	r.jobs.setInitLog("job-1", "compile", "Compilation Error in model fct_orders\n  column x does not exist")
	r.jobs.set("job-1", failed, "")

	rec := r.nextExit(t)

	assert.Equal(t, "Compilation Error in model fct_orders\n  column x does not exist", r.files.logs["a-1"])
	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	assert.Contains(t, rec.LastLines, "Compilation Error in model fct_orders")
	require.Len(t, rec.Output, 1)
	assert.Equal(t, "compile", rec.Output[0].Container, "the output counted is the container whose log the record carries")
}

// A failed init container's result block travels on its end only, never as
// the record's result block, which is the main container's: the record keeps
// its budget for the init container's own block.
func TestAFailedInitContainersBlockIsNotTheRecordsBlock(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	block := `{"op": "dependents_check", "status": "failed", "reason": "unowned_dependents"}`
	r.jobs.setInitLog("job-1", "dependents-check", "checking\n"+validationresult.SentinelBegin+"\n"+block+"\n"+validationresult.SentinelEnd)
	r.jobs.set("job-1", endedAfterInit("dependents-check", 1), "")

	rec := r.nextExit(t)

	assert.Empty(t, rec.ResultBlock)
	assert.Equal(t, block, rec.Containers[0].ResultBlock)
	assert.Contains(t, r.files.logs["a-1"], "checking", "the failed init container's log is the attempt's")
}

// holdingTestPolicy is a policy port that holds testPolicy.
func holdingTestPolicy() *policytest.Fake {
	file := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	file.Hold(testPolicy())
	return file
}
