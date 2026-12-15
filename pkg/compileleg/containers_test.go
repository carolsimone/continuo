package compileleg

import "testing"

// Every container of the parse-export leg, in either context, reads as one,
// and no other container of the compile Job does.
func TestIsParseContainer_TellsTheParseExportLegFromTheRestOfTheJob(t *testing.T) {
	for _, ctx := range []ParseContext{Prod, Candidate} {
		for _, name := range []string{ParseContainer(ctx), RehearsalContainer(ctx), CheckContainer(ctx)} {
			if !IsParseContainer(name) {
				t.Errorf("%s is a container of the parse-export leg", name)
			}
		}
	}
	for _, name := range []string{OverlayContainer, ExtrasScriptContainer, CompileContainer, ExtrasContainer,
		StageInContainer, StageOutContainer, ""} {
		if IsParseContainer(name) {
			t.Errorf("%q is not a container of the parse-export leg", name)
		}
	}
}

func TestTheContainerNamesOfEachContext(t *testing.T) {
	for got, want := range map[string]string{
		ParseContainer(Prod):          "parse-prod",
		RehearsalContainer(Prod):      "parse-prod-rehearsal",
		CheckContainer(Prod):          "parse-prod-check",
		ParseContainer(Candidate):     "parse-candidate",
		RehearsalContainer(Candidate): "parse-candidate-rehearsal",
		CheckContainer(Candidate):     "parse-candidate-check",
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

// The steps that move the compile Job's files, continuo's own (the worker's
// stage-in and stage-out, the copy of continuo-dbt into the pod, and the
// upload container of a compile Job an earlier version created before the
// upgrade), read as such, and no container that runs the project does, the
// compile container that writes the compiled code archive included.
func TestIsFileStep_TellsContinuosFileStepsFromTheProjectsContainers(t *testing.T) {
	for _, name := range []string{StageInContainer, StageOutContainer, ContinuoDbtSetupContainer, UploadContainer} {
		if !IsFileStep(name) {
			t.Errorf("%s moves the compile Job's files", name)
		}
	}
	for _, name := range []string{OverlayContainer, ExtrasScriptContainer, CompileContainer, ExtrasContainer,
		ParseContainer(Prod), RehearsalContainer(Candidate), CheckContainer(Prod), ""} {
		if IsFileStep(name) {
			t.Errorf("%q is not a step that moves the compile Job's files", name)
		}
	}
}

// The stage steps are the ones the worker adds to every pod of a recipe that
// names files.
func TestTheStageStepsAreTheWorkers(t *testing.T) {
	if StageInContainer != "stage-in" || StageOutContainer != "stage-out" {
		t.Errorf("stage steps %q and %q", StageInContainer, StageOutContainer)
	}
}
