package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/parsecache"
	"github.com/stretchr/testify/assert"
)

func running() model.PodObservation {
	return model.PodObservation{Name: "p", Phase: model.PodRunning,
		Main: model.ContainerObservation{Name: "dbt-job", StartedAt: at(4)}}
}

func finished(phase model.PodPhase, exit int32, reason string) model.PodObservation {
	return model.PodObservation{Name: "p", Phase: phase, Main: model.ContainerObservation{
		Name: "dbt-job", StartedAt: at(4), Terminated: true, ExitCode: exit, TerminatedReason: reason, FinishedAt: at(31)}}
}

func TestJobObservation_Ended(t *testing.T) {
	deleting := running()
	deleting.DeletingSince = at(20)
	cases := []struct {
		name string
		obs  model.JobObservation
		want bool
	}{
		{"the main container runs", model.JobObservation{JobPresent: true, Pods: []model.PodObservation{running()}}, false},
		{"the pod finished and the Job failed", model.JobObservation{JobPresent: true, JobFailed: true,
			Pods: []model.PodObservation{finished(model.PodFailed, 1, "Error")}}, true},
		{"the pod finished, the Job has not caught up", model.JobObservation{JobPresent: true,
			Pods: []model.PodObservation{finished(model.PodSucceeded, 0, "Completed")}}, false},
		{"a pod being deleted is not finished", model.JobObservation{JobPresent: true, JobFailed: true,
			Pods: []model.PodObservation{deleting}}, false},
		{"the Job is created, its pod is not", model.JobObservation{JobPresent: true}, false},
		{"the Job is deleting and its pods are gone", model.JobObservation{JobPresent: true, JobDeleting: true}, true},
		{"the Job and its pods are gone", model.JobObservation{}, true},
		{"the Job is gone, a pod still runs", model.JobObservation{Pods: []model.PodObservation{running()}}, false},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, c.obs.Ended(), c.name)
	}
}

func TestJobObservation_StartError(t *testing.T) {
	waiting := func(reason string, init bool) model.JobObservation {
		p := model.PodObservation{Name: "p", Phase: model.PodPending,
			Main: model.ContainerObservation{Name: "dbt-job", WaitingReason: "PodInitializing"}}
		c := model.ContainerObservation{Name: "c", WaitingReason: reason, WaitingMessage: "details"}
		if init {
			p.Inits = []model.ContainerObservation{c}
		} else {
			p.Main = c
		}
		return model.JobObservation{JobPresent: true, Pods: []model.PodObservation{p}}
	}
	cases := []struct {
		reason string
		init   bool
		want   pkgmodel.FailureReason
	}{
		{"ErrImagePull", false, pkgmodel.FailureReasonImagePull},
		{"ImagePullBackOff", true, pkgmodel.FailureReasonImagePull},
		{"InvalidImageName", false, pkgmodel.FailureReasonInvalidImage},
		{"CreateContainerConfigError", false, pkgmodel.FailureReasonMissingConfig},
		{"CreateContainerError", true, pkgmodel.FailureReasonCreateContainer},
	}
	for _, c := range cases {
		reason, msg, ok := waiting(c.reason, c.init).StartError()
		assert.True(t, ok, c.reason)
		assert.Equal(t, c.want, reason, c.reason)
		assert.Equal(t, c.reason+": details", msg, c.reason)
	}
	_, _, ok := waiting("ContainerCreating", false).StartError()
	assert.False(t, ok, "a container still being created is not a start error")
}

// A container whose image names its user by name, or runs as root, cannot
// start under runAsNonRoot: the kubelet refuses it with
// CreateContainerConfigError. The attempt fails image_user, with a message
// that says what is wrong with the image and how to fix it, and keeps
// Kubernetes' own words for an operator.
func TestJobObservation_StartError_AnImageUserKubernetesCannotCheckIsImageUser(t *testing.T) {
	waiting := func(container, message string) model.JobObservation {
		return model.JobObservation{JobPresent: true, Pods: []model.PodObservation{{Name: "p", Phase: model.PodPending,
			Main: model.ContainerObservation{Name: container, WaitingReason: "CreateContainerConfigError", WaitingMessage: message}}}}
	}
	cases := []struct {
		name      string
		container string
		message   string
		want      string
	}{
		{
			name:      "a user named by name",
			container: "dbt-job",
			message:   `container has runAsNonRoot and image has non-numeric user (dbt), cannot verify user is non-root (pod: "j-abc_default(1)", container: dbt-job)`,
			want: `the image of container dbt-job names its user "dbt" by name, so Kubernetes cannot check that it is not root: ` +
				`name the user by number, a number other than 0, in the image (for example USER 1000) ` +
				`(CreateContainerConfigError: container has runAsNonRoot and image has non-numeric user (dbt), cannot verify user is non-root (pod: "j-abc_default(1)", container: dbt-job))`,
		},
		{
			name:      "root",
			container: "python-job",
			message:   `container has runAsNonRoot and image will run as root (pod: "j-abc_default(1)", container: python-job)`,
			want: `the image of container python-job runs as root (user 0, or no USER): ` +
				`name a user by number, a number other than 0, in the image (for example USER 1000) ` +
				`(CreateContainerConfigError: container has runAsNonRoot and image will run as root (pod: "j-abc_default(1)", container: python-job))`,
		},
	}
	for _, c := range cases {
		reason, msg, ok := waiting(c.container, c.message).StartError()
		assert.True(t, ok, c.name)
		assert.Equal(t, pkgmodel.FailureReasonImageUser, reason, c.name)
		assert.Equal(t, c.want, msg, c.name)
	}

	reason, msg, ok := waiting("dbt-job", `secret "warehouse-conn" not found`).StartError()
	assert.True(t, ok)
	assert.Equal(t, pkgmodel.FailureReasonMissingConfig, reason, "a missing Secret stays missing_config")
	assert.Equal(t, `CreateContainerConfigError: secret "warehouse-conn" not found`, msg)
}

func TestJobObservation_AwaitingStop(t *testing.T) {
	deleting := running()
	deleting.DeletingSince = at(20)
	unknown := running()
	unknown.Phase = model.PodUnknown
	finishedDeleting := finished(model.PodFailed, 1, "Error")
	finishedDeleting.DeletingSince = at(40)
	assert.True(t, model.JobObservation{Pods: []model.PodObservation{deleting}}.AwaitingStop())
	assert.True(t, model.JobObservation{Pods: []model.PodObservation{unknown}}.AwaitingStop())
	assert.False(t, model.JobObservation{Pods: []model.PodObservation{finishedDeleting}}.AwaitingStop(), "a finished pod never runs again")
	assert.False(t, model.JobObservation{Pods: []model.PodObservation{running()}}.AwaitingStop())
}

func TestJobObservation_Facts(t *testing.T) {
	oom := finished(model.PodFailed, 137, "OOMKilled")
	oom.Main.TerminatedMessage = "out of memory"
	oom.Inits = []model.ContainerObservation{{Name: parsecache.ContainerName, Terminated: true, TerminatedMessage: parsecache.Hydrated}}
	f := model.JobObservation{JobPresent: true, JobFailed: true, JobFailureReason: "BackoffLimitExceeded",
		Pods: []model.PodObservation{oom}}.Facts(*at(60))
	assert.Equal(t, at(4), f.StartedAt)
	assert.Equal(t, at(31), f.FinishedAt)
	assert.Equal(t, code(137), f.ExitCode)
	assert.Equal(t, "dbt-job", f.FailedContainer)
	assert.Equal(t, "OOMKilled", f.TerminationReason)
	assert.Equal(t, "OOMKilled: out of memory", f.Message)
	assert.Equal(t, "BackoffLimitExceeded", f.JobFailureReason)
	assert.Equal(t, "hydrated", f.ParseCache)
	assert.Nil(t, f.AwaitingStopSince)

	initFailed := model.PodObservation{Name: "p", Phase: model.PodFailed,
		Main:  model.ContainerObservation{Name: "upload", WaitingReason: "PodInitializing"},
		Inits: []model.ContainerObservation{{Name: "compile", Terminated: true, ExitCode: 2, TerminatedReason: "Error", FinishedAt: at(12)}}}
	f = model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{initFailed}}.Facts(*at(60))
	assert.Equal(t, code(2), f.ExitCode, "the failed init container's exit code stands in for the main container's")
	assert.Equal(t, "compile", f.FailedContainer)
	assert.Equal(t, at(12), f.FinishedAt)
	assert.Nil(t, f.StartedAt)

	evicted := running()
	evicted.Phase, evicted.Reason, evicted.Message = model.PodFailed, "Evicted", "The node was low on resource: memory."
	f = model.JobObservation{JobPresent: true, Pods: []model.PodObservation{evicted}}.Facts(*at(60))
	assert.Equal(t, "Evicted", f.PodReason)
	assert.Equal(t, "The node was low on resource: memory.", f.Message)

	degraded := running()
	degraded.Inits = []model.ContainerObservation{{Name: parsecache.ContainerName, Terminated: true, TerminatedMessage: parsecache.DegradedPrefix + "no artifact"}}
	degraded.DeletingSince = at(50)
	f = model.JobObservation{JobPresent: true, JobSucceeded: true, Pods: []model.PodObservation{degraded}}.Facts(*at(60))
	assert.Equal(t, "degraded", f.ParseCache)
	assert.Equal(t, "no artifact", f.ParseCacheReason)
	assert.True(t, f.JobSucceeded)
	assert.Equal(t, at(60), f.AwaitingStopSince, "a pod being deleted starts the stop clock")
}

// A failed init container stands in for a main container that never
// terminated with its termination reason as well as its exit code, as the main
// container's own termination gives both: an init container killed for memory
// classifies oom_killed, and one that exited 137 for any other reason stays a
// plain exit code.
func TestJobObservation_FactsOfAFailedInitContainerKeepItsTerminationReason(t *testing.T) {
	for reason, want := range map[string]pkgmodel.FailureReason{
		"Error":     pkgmodel.FailureReasonExitCode,
		"OOMKilled": pkgmodel.FailureReasonOOMKilled,
	} {
		t.Run(reason, func(t *testing.T) {
			pod := model.PodObservation{Name: "p", Phase: model.PodFailed,
				Main: model.ContainerObservation{Name: "dbt-job", WaitingReason: "PodInitializing"},
				Inits: []model.ContainerObservation{{Name: model.DependentsCheckContainer, Terminated: true,
					ExitCode: 137, TerminatedReason: reason, FinishedAt: at(12)}}}

			f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

			assert.Equal(t, model.DependentsCheckContainer, f.FailedContainer)
			assert.Equal(t, code(137), f.ExitCode)
			assert.Equal(t, reason, f.TerminationReason)
			assert.Equal(t, want, model.Classify(f).Reason)
		})
	}
}

func TestJobObservation_Started(t *testing.T) {
	pending := model.PodObservation{Name: "p", Phase: model.PodPending,
		Main: model.ContainerObservation{Name: "dbt-job", WaitingReason: "ErrImagePull"}}
	assert.False(t, model.JobObservation{Pods: []model.PodObservation{pending}}.Started(), "no container ran")
	assert.False(t, model.JobObservation{}.Started(), "no pod exists")
	assert.True(t, model.JobObservation{Pods: []model.PodObservation{running()}}.Started())

	compiling := model.PodObservation{Name: "p", Phase: model.PodPending,
		Main:  model.ContainerObservation{Name: "upload", WaitingReason: "PodInitializing"},
		Inits: []model.ContainerObservation{{Name: "compile", StartedAt: at(3)}}}
	obs := model.JobObservation{Pods: []model.PodObservation{compiling}}
	assert.True(t, obs.Started(), "an init container running dbt has started the pod")
	assert.False(t, obs.MainStarted(), "the main container has not")

	initFailed := pending
	initFailed.Inits = []model.ContainerObservation{{Name: "compile", Terminated: true, ExitCode: 2}}
	assert.True(t, model.JobObservation{Pods: []model.PodObservation{initFailed}}.Started(), "a terminated init container ran")
}

// A pod that has not finished can still run, with or without its Job.
func TestJobObservation_HasUnfinishedPod(t *testing.T) {
	assert.False(t, model.JobObservation{}.HasUnfinishedPod(), "no pod")
	assert.False(t, model.JobObservation{Pods: []model.PodObservation{finished(model.PodFailed, 1, "Error")}}.HasUnfinishedPod(),
		"every pod finished")
	assert.True(t, model.JobObservation{Pods: []model.PodObservation{running()}}.HasUnfinishedPod(), "a pod whose Job is gone runs")
	assert.True(t, model.JobObservation{JobPresent: true, Pods: []model.PodObservation{
		finished(model.PodFailed, 1, "Error"), {Name: "q", Phase: model.PodPending}}}.HasUnfinishedPod(), "a second pod is pending")
}

// The team container of a load that overrides the seed's full refresh setting
// names why it refused on its termination message: the attempt fails with that
// reason, which run-controller never retries. Any other message of a failed
// container, and a reason on a container that exited 0, decide nothing.
func TestJobObservation_FactsReadTheReasonOfAFullRefreshFromTheTerminationMessage(t *testing.T) {
	for msg, want := range map[string]pkgmodel.FailureReason{
		"seed_full_refresh_macro_conflict: the project already defines a macro named should_full_refresh (macros/mine.sql)": pkgmodel.FailureReasonSeedFullRefreshMacroConflict,
		"seed_full_refresh_kept_table: dbt kept the table of analytics.fx and only inserted its rows (INSERT)":              pkgmodel.FailureReasonSeedFullRefreshKeptTable,
		"exit_code: a reason no step writes": pkgmodel.FailureReasonExitCode,
		"":                                   pkgmodel.FailureReasonExitCode,
	} {
		pod := finished(model.PodFailed, 3, "Error")
		pod.Main.TerminatedMessage = msg

		f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

		assert.Equal(t, want, model.Classify(f).Reason, msg)
		assert.Equal(t, pkgmodel.FailureClassInvalid == want.Class(), want != pkgmodel.FailureReasonExitCode, msg)
	}

	succeeded := finished(model.PodSucceeded, 0, "Completed")
	succeeded.Main.TerminatedMessage = "seed_full_refresh_kept_table: stale"
	f := model.JobObservation{JobPresent: true, JobSucceeded: true, Pods: []model.PodObservation{succeeded}}.Facts(*at(60))
	assert.True(t, model.Classify(f).Succeeded)
}

// Only an attempt whose dispatch overrides the seed's full refresh setting
// runs the steps that name a full refresh reason, so only its deployment takes
// that reason from a termination message; any other container that writes one
// fails as a plain exit code, which run-controller retries.
func TestDeployment_TakesAFullRefreshReasonOnlyWhenItsDispatchOverridesTheSetting(t *testing.T) {
	pod := finished(model.PodFailed, 3, "Error")
	pod.Main.TerminatedMessage = "seed_full_refresh_kept_table: dbt kept the table of analytics.fx"
	facts := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

	marked := command.DeployTask{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true}
	d := model.NewDeployment(marked, nil, *at(0))
	d.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonSeedFullRefreshKeptTable, model.Classify(d.Facts()).Reason)

	for _, cmd := range []command.DeployTask{{TaskID: "t", NodeType: "dbt-seed"}, {TaskID: "t", NodeType: "python-node"}} {
		d := model.NewDeployment(cmd, nil, *at(0))
		d.Observe(facts)
		assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason, cmd.NodeType)
	}
}

// failedInit is a compile pod whose init container name terminated with exit
// code exit, reason and message, so the main container never ran.
func failedInit(name string, exit int32, reason, message string) model.PodObservation {
	return model.PodObservation{Name: "p", Phase: model.PodFailed,
		Main: model.ContainerObservation{Name: "upload", WaitingReason: "PodInitializing"},
		Inits: []model.ContainerObservation{
			{Name: "extras-script", Terminated: true, ExitCode: 0, TerminatedReason: "Completed"},
			{Name: name, Terminated: true, ExitCode: exit, TerminatedReason: reason, TerminatedMessage: message, FinishedAt: at(50)},
		}}
}

// Only the main container runs the steps that name a full refresh reason, so a
// failed init container whose termination message happens to start with one
// keeps its exit code.
func TestJobObservation_AnInitContainerNeverNamesAFullRefreshReason(t *testing.T) {
	obs := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{
		failedInit("compile", 3, "Error", "seed_full_refresh_kept_table: not from continuo-dbt")}}
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(obs.Facts(*at(60))).Reason)
}

// continuo-dbt names why its seed load macro could not load a seed on Trino on
// its termination message: the attempt fails with that reason, which
// run-controller never retries.
func TestJobObservation_FactsReadTheReasonOfASeedLoadFromTheTerminationMessage(t *testing.T) {
	for msg, want := range map[string]pkgmodel.FailureReason{
		"seed_load_macro_conflict: the project already defines a seed materialization for the trino adapter (macros/seed.sql)": pkgmodel.FailureReasonSeedLoadMacroConflict,
		"seed_table_replace_unsupported: the catalog of analytics.fx cannot replace a table":                                   pkgmodel.FailureReasonSeedTableReplaceUnsupported,
		"seed_load_macro_unused: dbt loaded analytics.fx without continuo's seed load macro":                                   pkgmodel.FailureReasonSeedLoadMacroUnused,
		"seed_load_refused: the macro-paths of dbt_project.yml is a Jinja template":                                            pkgmodel.FailureReasonSeedLoadRefused,
	} {
		pod := finished(model.PodFailed, 3, "Error")
		pod.Main.TerminatedMessage = msg

		f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

		assert.Equal(t, want, model.Classify(f).Reason, msg)
		assert.Equal(t, pkgmodel.FailureClassInvalid, want.Class(), msg)
	}
}

// Only an attempt marked for the seed load macro runs continuo-dbt with the
// seed load, so only its deployment takes a seed load reason from a
// termination message; any other container that writes one fails as a plain
// exit code, which run-controller retries.
func TestDeployment_TakesASeedLoadReasonOnlyWhenItsDispatchIsMarkedForTheSeedLoadMacro(t *testing.T) {
	pod := finished(model.PodFailed, 3, "Error")
	pod.Main.TerminatedMessage = "seed_table_replace_unsupported: the catalog of analytics.fx cannot replace a table"
	facts := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

	marked := command.DeployTask{TaskID: "t", NodeType: "dbt-seed", SeedLoadMacro: true}
	d := model.NewDeployment(marked, nil, *at(0))
	d.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonSeedTableReplaceUnsupported, model.Classify(d.Facts()).Reason)

	for _, cmd := range []command.DeployTask{
		{TaskID: "t", NodeType: "dbt-seed"},
		{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true},
		{TaskID: "t", NodeType: "python-node"},
	} {
		d := model.NewDeployment(cmd, nil, *at(0))
		d.Observe(facts)
		assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason, cmd)
	}

	pod.Main.TerminatedMessage = "seed_full_refresh_kept_table: dbt kept the table of analytics.fx"
	facts = model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))
	d = model.NewDeployment(marked, nil, *at(0))
	d.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason,
		"a full refresh reason needs the override, not the seed load macro")
}

// continuo-dbt names seed_load_refused when a check before dbt finds that dbt
// would not load the copy holding continuo's macros, for an operator's full
// refresh as for a seed load on Trino, so a deployment of either keeps it; the
// other seed load reasons belong to the seed load macro alone.
func TestDeployment_TakesSeedLoadRefusedForEitherMacro(t *testing.T) {
	pod := finished(model.PodFailed, 3, "Error")
	pod.Main.TerminatedMessage = "seed_load_refused: DBT_PROJECT_DIR (/elsewhere) names a project outside the image's working directory"
	facts := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

	for _, cmd := range []command.DeployTask{
		{TaskID: "t", NodeType: "dbt-seed", SeedLoadMacro: true},
		{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true},
	} {
		d := model.NewDeployment(cmd, nil, *at(0))
		d.Observe(facts)
		assert.Equal(t, pkgmodel.FailureReasonSeedLoadRefused, model.Classify(d.Facts()).Reason, cmd)
	}
	d := model.NewDeployment(command.DeployTask{TaskID: "t", NodeType: "dbt-seed"}, nil, *at(0))
	d.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason)
}

// An attempt that started no container within the start timeout says why: its
// pod started no container, or Kubernetes created no pod for its Job at all,
// which happens when something refuses the pod before it exists (a missing Job
// ServiceAccount, a ResourceQuota, an admission policy).
func TestJobObservation_StartTimeoutMessage(t *testing.T) {
	pending := model.JobObservation{JobPresent: true, Pods: []model.PodObservation{{Name: "p", Phase: model.PodPending}}}
	assert.Equal(t, "no container of the pod had started 15m0s after the Job was created",
		pending.StartTimeoutMessage(15*time.Minute))

	noPod := model.JobObservation{JobPresent: true}
	assert.Equal(t, "15m0s after the Job was created, Kubernetes had created no pod for it: "+
		"a missing Job ServiceAccount, a ResourceQuota or an admission policy can refuse its pods",
		noPod.StartTimeoutMessage(15*time.Minute))
}
