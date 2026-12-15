package recipes

import (
	"os"
	"slices"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// continuo-dbt (execution-controller/cmd/continuo-dbt) is a static program in
// continuo's own continuo-dbt image, never in a team's: a team's image holds
// only its own dbt, its project and a user named by number. A pod whose team
// container runs it gets the setup init container continuoDbtSetupContainer,
// which copies the program into the continuo-bin scratch folder, and the team
// container runs continuoDbtPath from there, read-only, as its one plain
// command.
const (
	continuoDbtScratch        = "continuo-bin"
	continuoDbtDir            = "/continuo-bin"
	continuoDbtPath           = continuoDbtDir + "/continuo-dbt"
	continuoDbtInImage        = "/continuo-dbt"
	continuoDbtSetupContainer = compileleg.ContinuoDbtSetupContainer
)

// withContinuoDbt makes continuo-dbt reach p: it adds the setup init
// container, first, which copies the program from the image
// CONTINUO_DBT_IMAGE names (config.Load requires it at boot), and the
// continuo-bin scratch folder, and mounts that folder read-only in each
// container, init or main, that containers names.
func withContinuoDbt(p *pod, containers ...string) {
	setup := recipe.Container{
		Name:    continuoDbtSetupContainer,
		Image:   os.Getenv("CONTINUO_DBT_IMAGE"),
		Command: []string{continuoDbtInImage, "install", continuoDbtPath},
		Mounts:  []recipe.Mount{{Scratch: continuoDbtScratch, Path: continuoDbtDir}},
		Profile: recipe.ProfileNonroot,
	}
	p.inits = append([]recipe.Container{setup}, p.inits...)
	p.scratch = append(p.scratch, continuoDbtScratch)
	mount := recipe.Mount{Scratch: continuoDbtScratch, Path: continuoDbtDir, ReadOnly: true}
	for _, c := range p.containers() {
		if slices.Contains(containers, c.Name) {
			c.Mounts = append(c.Mounts, mount)
		}
	}
}
