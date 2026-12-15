package recipes

import (
	"os"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// mask and continuo-dbt (execution-controller/cmd/mask and cmd/continuo-dbt)
// are continuo's static programs in its continuo-dbt image, never in a team's:
// a team's image holds only its own dbt, its project and a user named by
// number. A pod that has a container with a secret role, or one that runs
// continuo-dbt, gets the init container recipe.MaskSetupContainer first,
// which copies both programs into the continuo-bin scratch folder. Each
// container with a secret role runs maskPath, read-only from there, around
// its command (`/continuo-bin/mask -- <command>`), so every secret value it
// prints is masked before the line leaves the pod; a container that runs
// continuo-dbt runs continuoDbtPath from there as its command, under mask.
const (
	binScratch      = "continuo-bin"
	binDir          = "/continuo-bin"
	maskPath        = binDir + "/mask"
	continuoDbtPath = binDir + "/continuo-dbt"
	maskInImage     = "/mask"
)

// withMask runs every container of p, init or main, that carries a secret
// role under mask, and makes mask and continuo-dbt reach every container that
// runs them: it adds the setup init container, first, which copies both from
// the image CONTINUO_DBT_IMAGE names (config.Load requires it at boot) into
// the continuo-bin scratch folder, and mounts that folder read-only in each
// container that carries a role or runs continuo-dbt. A pod with neither is
// left as it is. Every builder calls it once its containers are all in place,
// before withTmps (finishPod).
func withMask(p *pod) {
	mount := recipe.Mount{Scratch: binScratch, Path: binDir, ReadOnly: true}
	used := false
	for _, c := range p.containers() {
		runsContinuoDbt := len(c.Command) > 0 && c.Command[0] == continuoDbtPath
		if len(c.Roles) == 0 && !runsContinuoDbt {
			continue
		}
		used = true
		c.Mounts = append(c.Mounts, mount)
		if len(c.Roles) > 0 {
			c.Command = append([]string{maskPath, "--"}, c.Command...)
		}
	}
	if !used {
		return
	}
	setup := recipe.Container{
		Name:    recipe.MaskSetupContainer,
		Image:   os.Getenv("CONTINUO_DBT_IMAGE"),
		Command: []string{maskInImage, "install", binDir},
		Mounts:  []recipe.Mount{{Scratch: binScratch, Path: binDir}},
		Profile: recipe.ProfileNonroot,
	}
	p.inits = append([]recipe.Container{setup}, p.inits...)
	p.scratch = append(p.scratch, binScratch)
}

// finishPod is the last step of every builder: it runs the containers with a
// secret role under mask (withMask), then gives every container on a
// read-only root filesystem a /tmp of its own (withTmps).
func finishPod(p *pod) {
	withMask(p)
	withTmps(p)
}
