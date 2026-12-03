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
	for _, name := range []string{OverlayContainer, ExtrasScriptContainer, CompileContainer, ExtrasContainer, UploadContainer, ""} {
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
