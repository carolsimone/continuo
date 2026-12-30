package workerconn

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
)

// RunIntent asks a worker to run one attempt with its recipe, creating its
// Job no later than StartBy. It is written with no number, in the
// transaction that hands the attempt to the worker, and gets its number when
// the execution-controller instance that holds the worker's lease sends it
// (Intent).
type RunIntent struct {
	Identity
	Attempt uuid.UUID
	StartBy time.Time
	Recipe  recipe.Recipe
	// Files are where execution-controller keeps each file the recipe names,
	// by the recipe's id for it. The recipe itself never says where.
	Files map[string]FilePlace
}

// FilePlace is where execution-controller keeps one file a Run's recipe
// names: Location, an object-storage URI (s3://bucket/key), and whether the
// file is an output, which the worker's Deliver writes there, or an input,
// which the worker's Fetch reads from there. An output with Folder set is an
// archive whose members are kept each as an object of its own in the folder
// Location names (an s3:// URI that ends in /), under the member's name.
type FilePlace struct {
	Location string
	Output   bool
	Folder   bool
}

// RunPlan is the recipe of one attempt's Job and where execution-controller
// keeps each file it names.
type RunPlan struct {
	Recipe recipe.Recipe
	Files  map[string]FilePlace
}

// Check reports what is wrong with p: a file of the recipe with no place, or
// a place of the other direction, a folder that is no output's place or
// whose location does not end in /, an archive (recipe.File.Archive) kept
// in no folder or a folder that keeps no archive, and a place the recipe
// names no file for.
func (p RunPlan) Check() error {
	var problems []error
	named := map[string]bool{}
	for _, list := range []struct {
		files  []recipe.File
		output bool
	}{{p.Recipe.Inputs, false}, {p.Recipe.Outputs, true}} {
		for _, f := range list.files {
			named[f.ID] = true
			place, ok := p.Files[f.ID]
			switch {
			case !ok || place.Location == "":
				problems = append(problems, fmt.Errorf("file %q of the recipe has no place", f.ID))
			case place.Output != list.output:
				problems = append(problems, fmt.Errorf("file %q has a place of the other direction", f.ID))
			case place.Folder && (!place.Output || !strings.HasSuffix(place.Location, "/")):
				problems = append(problems, fmt.Errorf("file %q is kept in a folder, which only an output's place, ending in /, is", f.ID))
			case place.Folder != f.Archive:
				problems = append(problems, fmt.Errorf("file %q is kept in a folder only when it is an archive the worker stamps member by member", f.ID))
			}
		}
	}
	for id := range p.Files {
		if !named[id] {
			problems = append(problems, fmt.Errorf("the place of file %q names no file of the recipe", id))
		}
	}
	return errors.Join(problems...)
}

// The kinds of intent, as worker_intents.kind holds them.
const (
	// IntentKindRun asks the worker to run an attempt with its recipe.
	IntentKindRun = "run"
	// IntentKindStop asks the worker to end an attempt: it deletes the
	// attempt's Job and waits until no pod of it can run again.
	IntentKindStop = "stop"
	// IntentKindClaim asks the worker to tell what it holds of an attempt, and
	// starts nothing.
	IntentKindClaim = "claim"
	// IntentKindStopRun asks the worker to end every attempt of a run and to
	// refuse any later Run of it: it deletes the run's Jobs and waits until
	// no pod of them can run again.
	IntentKindStopRun = "stop_run"
)

// Intent is one numbered intent of a worker, as the execution-controller
// instance that holds the worker's lease sends it. StartBy and Recipe are set
// for a Run and empty for every other kind, and TaskAttempt for a Run of an
// attempt of a task. A StopRun names its Run and the
// Attempts it ends, and no Attempt. A Claim carries Adoptable, the Job an
// execution-controller of an earlier version created for the attempt itself.
type Intent struct {
	Identity
	Number      uint64
	Kind        string
	Attempt     uuid.UUID
	StartBy     time.Time
	Recipe      recipe.Recipe
	TaskAttempt *TaskAttempt
	Run         uuid.UUID
	Attempts    []uuid.UUID
	Adoptable   AdoptableJob
}

// TaskAttempt names one attempt of a task as the tenant knows it, for the
// attempt's node telemetry: its node, by project, schema and table, the schedule
// of its run, its run and task, its number among the attempts of the task (from
// 0) and the release the run runs on. TaskReadyAt and DispatchedAt are the two
// moments only run-controller stamps: when the task was ready to be dispatched,
// nil on an attempt with no continuo lease wait, and when the attempt was dispatched. A
// dispatch that told no release or moment leaves it empty.
type TaskAttempt struct {
	TenantID     string
	ProjectName  string
	SchemaName   string
	TableName    string
	ScheduleName string
	RunID        string
	TaskID       string
	Number       int
	ReleaseID    string
	TaskReadyAt  *time.Time
	DispatchedAt *time.Time
}

// AdoptableJob describes a Job the worker did not create, which it adopts
// for an attempt it claims when it holds no Job of its own for the attempt: a
// Job of this Name that carries no worker label and every one of these
// Labels. An execution-controller of an earlier version created such a Job
// itself.
type AdoptableJob struct {
	Name   string
	Labels map[string]string
}

// ErrLeaseLost is the error, wrapped, of numbering intents for a lease this
// instance no longer holds at its epoch: a newer connection took it.
var ErrLeaseLost = errors.New("the worker's lease is no longer held at this epoch by this instance")

// Progress is what the worker knows of an attempt it holds. AcceptedIntent is
// the Run of the attempt the worker acted on, or the Claim it adopted the
// attempt's Job for, zero when there is none, Running the attempt's main
// container once it started, and Telemetry the attempt's moments, where its pod
// runs and how much memory it may use, as far as the worker knows them. DoneUpTo,
// when not zero, is the worker's "done up to". Snapshot is true for the progress
// of an attempt in the worker's snapshot, which lists the attempts the worker
// holds.
type Progress struct {
	Attempt        uuid.UUID
	AcceptedIntent uint64
	Running        *ContainerRunning
	Telemetry      Telemetry
	DoneUpTo       uint64
	Snapshot       bool
}

// ContainerRunning is a container of an attempt that started running, Since
// that time; Main is true for the pod's main container.
type ContainerRunning struct {
	Container string
	Main      bool
	Since     time.Time
}
