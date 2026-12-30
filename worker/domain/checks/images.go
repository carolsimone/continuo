package checks

import (
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// Images are continuo's images the worker's Jobs run, which the images check
// pulls: the worker's own (WORKER_IMAGE), which the stage steps run;
// continuo-dbt's (CONTINUO_DBT_IMAGE), which every mask-setup step runs; and
// the validation runtime (VALIDATION_IMAGE), which a release check's Jobs
// and the warehouse check run.
type Images struct {
	Worker      string
	ContinuoDbt string
	Validation  string
}

// imagesValidation is the container of the images check's Job that runs the
// validation runtime.
const imagesValidation = "validation"

// ImagesJob is the recipe of the images check's Job. Its three containers
// start together, so each image that cannot be pulled is named: the worker's
// image runs its stage-in step with no file, continuo-dbt's copies mask into
// a scratch folder, and the validation runtime prints its version. The first two
// are the steps every Job runs, so they carry those steps' names and get their
// fixed size (jobsize.Settings.Of). None of the three carries a secret role.
func ImagesJob(im Images) recipe.Recipe {
	r := newJob("images", "")
	r.Containers = []recipe.Container{
		{Name: recipe.StageInContainer, Image: im.Worker, Command: []string{"worker", "stage-in"},
			Env: []recipe.EnvVar{{Name: StageFilesEnv, Value: "[]"}}, Profile: recipe.ProfileNonroot},
		{Name: recipe.MaskSetupContainer, Image: im.ContinuoDbt, Command: recipe.MaskInstallCommand(continuoBinPath), Profile: recipe.ProfileNonroot,
			Mounts: []recipe.Mount{{Scratch: continuoBin, Path: continuoBinPath}, {Scratch: "tmp-" + recipe.MaskSetupContainer, Path: "/tmp"}}},
		{Name: imagesValidation, Image: im.Validation, Command: []string{"continuo-runtime", "--version"}, Profile: recipe.ProfileNonroot,
			Mounts: []recipe.Mount{{Scratch: "tmp-" + imagesValidation, Path: "/tmp"}}},
	}
	return withScratch(r)
}

// StageFilesEnv is the variable the stage-in step reads the files it moves
// from (the worker's adapters/stage.Env): the images check gives it none.
const StageFilesEnv = "CONTINUO_STAGE_FILES"

// ImagesProblem is why the images check failed, given how its Job ended, or
// the empty text when every image was pulled and ran: each container that
// could not start or did not exit 0, naming its image.
func ImagesProblem(o JobOutcome) string {
	if o.Problem != "" {
		return "the images check's Job " + o.Problem
	}
	var problems []string
	for _, c := range o.Containers {
		switch {
		case c.Waiting != "":
			problems = append(problems, "cannot pull or start "+c.Image+": "+bounded(c.Waiting, maxDetailBytes))
		case !c.Ended || c.ExitCode != 0:
			problems = append(problems, c.Image+" did not run: "+failure(c))
		}
	}
	return bounded(strings.Join(problems, "; "), maxProblemBytes)
}
