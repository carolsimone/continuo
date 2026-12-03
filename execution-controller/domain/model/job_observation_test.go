package model_test

import (
	"testing"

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

// A team container that runs continuo-dbt on an image without it ends before it
// starts, with the container runtime's StartError naming the program. The
// attempt fails as dbt_base_image_outdated, never retried, and its message
// names the dbt base image version to rebuild on, with the runtime's own words;
// any other StartError stays a plain exit code.
func TestJobObservation_FactsReadAnImageWithoutContinuoDbtAsAnOutdatedBaseImage(t *testing.T) {
	for _, c := range []struct{ reason, msg string }{
		{"StartError", `failed to create containerd task: failed to create shim task: OCI runtime create failed: runc create failed: ` +
			`unable to start container process: error during container init: exec: "continuo-dbt": executable file not found in $PATH`},
		{"ContainerCannotRun", "executable file `continuo-dbt` not found in $PATH: No such file or directory"},
	} {
		pod := finished(model.PodFailed, 128, c.reason)
		pod.Main.TerminatedMessage = c.msg

		f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

		v := model.Classify(f)
		assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, v.Reason, c.reason)
		assert.Equal(t, pkgmodel.FailureClassInvalid, v.Reason.Class())
		msg, ok := f.OutdatedBaseImageMessage()
		assert.True(t, ok)
		assert.Contains(t, msg, "the image has no continuo-dbt", c.reason)
		assert.Contains(t, msg, "rebuild the image on continuo-dbt-base v0.26.0 or later", c.reason)
		assert.Contains(t, msg, c.msg, "the runtime's own words stay")
	}

	other := finished(model.PodFailed, 128, "StartError")
	other.Main.TerminatedMessage = `exec: "customname-dbt": executable file not found in $PATH`
	f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{other}}.Facts(*at(60))
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(f).Reason, "the team's own command missing is the team's command")
	_, ok := f.OutdatedBaseImageMessage()
	assert.False(t, ok)
}

// A continuo-dbt older than the task needs does not understand its arguments
// and names dbt_base_image_outdated on its termination message, which the
// attempt takes as its reason, with the version to rebuild on.
func TestJobObservation_FactsReadAnOlderContinuoDbtAsAnOutdatedBaseImage(t *testing.T) {
	pod := finished(model.PodFailed, 2, "Error")
	pod.Main.TerminatedMessage = "dbt_base_image_outdated: continuo-dbt does not understand its arguments (unrecognized arguments: --a-new-step)"

	f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

	assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, model.Classify(f).Reason)
	msg, ok := f.OutdatedBaseImageMessage()
	assert.True(t, ok)
	assert.Equal(t, "the image's continuo-dbt is older than this task needs (continuo-dbt does not understand its arguments "+
		"(unrecognized arguments: --a-new-step)); rebuild the image on continuo-dbt-base v0.26.0 or later, or copy "+
		"/usr/local/bin/continuo-dbt from that image into it", msg)
}

// Only a team container that runs continuo-dbt can lack it: a full refresh
// that overrides the seed's setting and the seed build of a fix's release
// check. Any other attempt whose container could not start keeps the runtime's
// message as a plain exit code, even when the message happens to name the
// program, as a path such as /app/continuo-dbt-demo would.
func TestDeployment_TakesAnOutdatedBaseImageOnlyWhenItsContainerRunsContinuoDbt(t *testing.T) {
	pod := finished(model.PodFailed, 128, "StartError")
	pod.Main.TerminatedMessage = `exec: "continuo-dbt": executable file not found in $PATH`
	facts := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{pod}}.Facts(*at(60))

	runs := []*model.Deployment{
		model.NewDeployment(command.DeployTask{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true}, nil, *at(0)),
		model.NewSeedBuildDeployment(command.ValidationDeployTask{ReleaseID: "r", NodeID: "seed.a", NodeType: "dbt-seed",
			SourceOverlayURI: "s3://continuo/overlays/r.tar.gz"}, nil, *at(0)),
	}
	for _, d := range runs {
		d.Observe(facts)
		assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, model.Classify(d.Facts()).Reason, d.Mode())
	}

	others := []*model.Deployment{
		model.NewDeployment(command.DeployTask{TaskID: "t", NodeType: "dbt-seed"}, nil, *at(0)),
		model.NewSeedBuildDeployment(command.ValidationDeployTask{ReleaseID: "r", NodeID: "seed.a", NodeType: "dbt-seed"}, nil, *at(0)),
	}
	for _, d := range others {
		d.Observe(facts)
		assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason, d.Mode())
		assert.Equal(t, `StartError: exec: "continuo-dbt": executable file not found in $PATH`, d.Facts().Message,
			"the runtime's own message stays")
		_, ok := d.Facts().OutdatedBaseImageMessage()
		assert.False(t, ok)
	}
}

// On CRI-O a command the image does not hold fails when the main container is
// created (CreateContainerError), before it ever terminates: when the message
// names continuo-dbt the start error is dbt_base_image_outdated, which only an
// attempt whose team container runs continuo-dbt keeps when it ends the
// attempt; any other attempt ends create_container.
func TestJobObservation_ACreateContainerErrorNamingContinuoDbtIsAnOutdatedBaseImage(t *testing.T) {
	msg := "executable file `continuo-dbt` not found in $PATH: No such file or directory"
	obs := model.JobObservation{JobPresent: true, Pods: []model.PodObservation{{Name: "p", Phase: model.PodPending,
		Main: model.ContainerObservation{Name: "dbt-job", WaitingReason: "CreateContainerError", WaitingMessage: msg}}}}

	reason, got, ok := obs.StartError()
	assert.True(t, ok)
	assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, reason)
	assert.Equal(t, "CreateContainerError: "+msg, got)

	override := model.NewDeployment(command.DeployTask{TaskID: "t", NodeType: "dbt-seed", OverridesFullRefreshSetting: true}, nil, *at(0))
	plain := model.NewDeployment(command.DeployTask{TaskID: "t", NodeType: "dbt-seed"}, nil, *at(0))
	for d, want := range map[*model.Deployment]pkgmodel.FailureReason{
		override: pkgmodel.FailureReasonDbtBaseImageOutdated, plain: pkgmodel.FailureReasonCreateContainer} {
		assert.NoError(t, d.Reserve())
		assert.NoError(t, d.MarkStarted(*at(1)))
		assert.NoError(t, d.BeginTermination(reason, got))
		assert.Equal(t, want, model.Classify(d.Facts()).Reason)
		assert.Equal(t, "CreateContainerError: "+msg, d.Facts().Message)
	}
	out, ok := override.Facts().OutdatedBaseImageMessage()
	assert.True(t, ok)
	assert.Contains(t, out, "rebuild the image on continuo-dbt-base v0.26.0 or later")
}

// Only a message that names continuo-dbt as the executable the runtime looked
// for counts, in a main container or in an init container (the compile Job's
// team containers are init containers): a runtime message that names a pod or
// a path that merely contains the word (a seed named continuo_dbt_rates gives
// a Job named continuo-dbt-rates-…) is the ordinary start error.
func TestJobObservation_OnlyAMissingContinuoDbtExecutableIsAnOutdatedBaseImage(t *testing.T) {
	quoted := "executable file `continuo-dbt` not found in $PATH: No such file or directory"
	initPod := model.PodObservation{Name: "p", Phase: model.PodPending,
		Main:  model.ContainerObservation{Name: "upload", WaitingReason: "PodInitializing"},
		Inits: []model.ContainerObservation{{Name: "compile", WaitingReason: "CreateContainerError", WaitingMessage: quoted}}}
	reason, got, ok := model.JobObservation{JobPresent: true, Pods: []model.PodObservation{initPod}}.StartError()
	assert.True(t, ok)
	assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, reason, "the compile Job's team containers are init containers")
	assert.Equal(t, "CreateContainerError: "+quoted, got)

	otherInit := initPod
	otherInit.Inits = []model.ContainerObservation{{Name: "overlay", WaitingReason: "CreateContainerError", WaitingMessage: "no space left on device"}}
	reason, _, ok = model.JobObservation{JobPresent: true, Pods: []model.PodObservation{otherInit}}.StartError()
	assert.True(t, ok)
	assert.Equal(t, pkgmodel.FailureReasonCreateContainer, reason)

	reserved := `the container name "k8s_dbt-job_continuo-dbt-rates-7f9_default_0" is already in use`
	mainPod := model.PodObservation{Name: "p", Phase: model.PodPending,
		Main: model.ContainerObservation{Name: "dbt-job", WaitingReason: "CreateContainerError", WaitingMessage: reserved}}
	reason, _, ok = model.JobObservation{JobPresent: true, Pods: []model.PodObservation{mainPod}}.StartError()
	assert.True(t, ok)
	assert.Equal(t, pkgmodel.FailureReasonCreateContainer, reason, "a name that contains the word is not the executable")

	path := finished(model.PodFailed, 128, "StartError")
	path.Main.TerminatedMessage = "error during container init: chdir to cwd (\"/app/continuo-dbt-demo\"): no such file or directory"
	f := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{path}}.Facts(*at(60))
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(f).Reason, "a path that contains the word is not the executable")

	missingInterpreter := finished(model.PodFailed, 128, "StartError")
	missingInterpreter.Main.TerminatedMessage = "error during container init: exec /usr/local/bin/continuo-dbt: no such file or directory"
	f = model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{missingInterpreter}}.Facts(*at(60))
	assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, model.Classify(f).Reason,
		"continuo-dbt found but not runnable (no /usr/bin/env) is the program the runtime could not start")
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

// A team init container that runs continuo-dbt on an image without it, or with
// an older one, ends before the main container runs: the attempt takes
// dbt_base_image_outdated from it, as from a main container, and names the
// version to rebuild on; an init container that failed another way keeps its
// exit code.
func TestJobObservation_FactsReadAnInitContainerWithoutContinuoDbtAsAnOutdatedBaseImage(t *testing.T) {
	for _, c := range []struct {
		exit            int32
		reason, message string
		want            string
	}{
		{128, "StartError", `exec: "continuo-dbt": executable file not found in $PATH`, "the image has no continuo-dbt"},
		{2, "Error", "dbt_base_image_outdated: continuo-dbt does not understand its arguments (unrecognized arguments: --overlay=/shared/overlay)",
			"the image's continuo-dbt is older than this task needs"},
	} {
		obs := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{failedInit("compile", c.exit, c.reason, c.message)}}
		f := obs.Facts(*at(60))
		assert.Equal(t, "compile", f.FailedContainer)
		assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, model.Classify(f).Reason, c.reason)
		msg, ok := f.OutdatedBaseImageMessage()
		assert.True(t, ok, c.reason)
		assert.Contains(t, msg, c.want, c.reason)
		assert.Contains(t, msg, "rebuild the image on continuo-dbt-base v0.26.0 or later", c.reason)
	}

	obs := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{failedInit("compile", 2, "Error", "")}}
	f := obs.Facts(*at(60))
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(f).Reason)
	_, ok := f.OutdatedBaseImageMessage()
	assert.False(t, ok)
}

// The compile Job of a fix's release check runs its team containers through
// continuo-dbt, so its deployment keeps dbt_base_image_outdated; the compile
// Job of a release, which runs the team's commands as they are, keeps the
// runtime's message as a plain exit code.
func TestDeployment_AFixsCompileTakesAnOutdatedBaseImage(t *testing.T) {
	facts := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{
		failedInit("compile", 128, "StartError", `exec: "continuo-dbt": executable file not found in $PATH`)}}.Facts(*at(60))

	fix := model.NewCompileDeployment(command.ValidationDeployTask{ReleaseID: "r-r1-t1", NodeID: "core", NodeType: "dbt-model",
		SourceOverlayURI: "s3://continuo/core/r-r1-t1/source-overlay.tar.gz"}, nil, *at(0))
	fix.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonDbtBaseImageOutdated, model.Classify(fix.Facts()).Reason)

	release := model.NewCompileDeployment(command.ValidationDeployTask{ReleaseID: "r", NodeID: "core", NodeType: "dbt-model"}, nil, *at(0))
	release.Observe(facts)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(release.Facts()).Reason)
	_, ok := release.Facts().OutdatedBaseImageMessage()
	assert.False(t, ok)
}

// Only the main container runs the steps that name a full refresh reason, so a
// failed init container whose termination message happens to start with one
// keeps its exit code.
func TestJobObservation_AnInitContainerNeverNamesAFullRefreshReason(t *testing.T) {
	obs := model.JobObservation{JobPresent: true, JobFailed: true, Pods: []model.PodObservation{
		failedInit("dependents-check", 3, "Error", "seed_full_refresh_kept_table: not from continuo-dbt")}}
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(obs.Facts(*at(60))).Reason)
}
