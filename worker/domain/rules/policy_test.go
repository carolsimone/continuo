package rules_test

import (
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// salesPolicy gives the warehouse role to the team image acme/sales, to run
// dbt run and dbt seed, and names no other role.
func salesPolicy(t *testing.T) policy.File {
	t.Helper()
	f, err := policy.New(map[string][]policy.Entry{"warehouse": {
		{Image: "acme/sales", Commands: [][]string{{"dbt", "run"}, {"dbt", "seed"}}},
	}})
	require.NoError(t, err)
	return f
}

// withCommand is the one-container task with its container's image, roles
// and command replaced.
func withCommand(image string, roles []recipe.Role, command ...string) recipe.Recipe {
	r := task(image, 3600)
	r.Containers[0].Roles = roles
	r.Containers[0].Command = command
	return r
}

// A container that carries a role must pass the policy file: a role the file
// does not name, an image it does not list for the role and a command it
// does not list are each refused with policy_refused, the text naming the
// role, the image's repository, the container and the command.
func TestAContainerWithARoleThatTheFileDoesNotAllowIsRefused(t *testing.T) {
	tools := "registry.acme.com/tools@" + digest
	for _, c := range []struct {
		name string
		r    recipe.Recipe
		text string
	}{
		{"an image the file does not list", withCommand(tools, []recipe.Role{warehouseRole}, "dbt", "run", "--select", "x"),
			"role warehouse may not go to registry.acme.com/tools: container dbt-job runs `dbt run --select x` in it"},
		{"a command the file does not list", withCommand(teamImage, []recipe.Role{warehouseRole}, "dbt", "run-operation", "grant"),
			"role warehouse may not run `dbt run-operation grant` in docker.io/acme/sales: container dbt-job"},
		{"a role the file does not name", withCommand(teamImage, []recipe.Role{csvSourceRole}, "dbt", "run"),
			"role csv_source may not go to docker.io/acme/sales: container dbt-job runs `dbt run` in it"},
		{"the second role of a container", withCommand(teamImage, []recipe.Role{warehouseRole, csvSourceRole}, "dbt", "run"),
			"role csv_source may not go to docker.io/acme/sales: container dbt-job runs `dbt run` in it"},
		{"the image's own command", withCommand(teamImage, []recipe.Role{warehouseRole}),
			"role warehouse may not go to container dbt-job, which runs no command the policy file can check, in docker.io/acme/sales"},
	} {
		refusal, refused := workerRules.Policy(c.r, salesPolicy(t))
		require.True(t, refused, c.name)
		assert.Equal(t, pkgmodel.WorkerRefusalPolicyRefused, refusal.Rule, c.name)
		assert.Equal(t, c.text, refusal.Text, c.name)
	}
}

// A container with no role is not checked, whatever it runs; one whose role
// and command the file lists passes.
func TestWhatTheFileAllowsPasses(t *testing.T) {
	for _, r := range []recipe.Recipe{
		withCommand(teamImage, []recipe.Role{warehouseRole}, "dbt", "run", "--select", "fct_orders"),
		withCommand(teamImage, nil, "sh", "-c", "anything"),
		withCommand(teamImage, nil),
	} {
		refusal, refused := workerRules.Policy(r, salesPolicy(t))
		assert.False(t, refused, refusal.Text)
	}
}

// The first container that breaks the file, in the order of the recipe's
// containers, names the refusal.
func TestTheFirstContainerThatBreaksTheFileNamesTheRefusal(t *testing.T) {
	r := withCommand(teamImage, []recipe.Role{warehouseRole}, "dbt", "test")
	second := r.Containers[0]
	second.Name, second.Command = "second", []string{"dbt", "build"}
	r.Containers = append(r.Containers, second)
	refusal, refused := workerRules.Policy(r, salesPolicy(t))
	require.True(t, refused)
	assert.Equal(t, "role warehouse may not run `dbt test` in docker.io/acme/sales: container dbt-job", refusal.Text)
}

// continuo-dbt is a wrapper only at the path its copy step installs it, in a
// container that reads the folder the copy step writes, where the copy step
// mounts it: there the worker checks the command after continuo-dbt's
// "--". Anywhere else the path is the command, which the file does not list.
func TestContinuoDbtIsAWrapperOnlyWhereItsCopyStepPutsIt(t *testing.T) {
	seed := func() recipe.Recipe {
		r := task(teamImage, 3600)
		r.Scratch = []string{"continuo-bin", "other"}
		r.Containers = []recipe.Container{
			{Name: "mask-setup", Init: true, Image: continuoDbt, Command: []string{"/mask", "install", "/continuo-bin"},
				Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileNonroot},
			{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
				Command: []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--full-refresh=analytics.fx", "--", "dbt", "seed", "--select", "fx"},
				Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}, Profile: recipe.ProfileBase},
		}
		return r
	}
	refusal, refused := workerRules.Policy(seed(), salesPolicy(t))
	assert.False(t, refused, refusal.Text)

	notCopied := seed()
	notCopied.Containers = notCopied.Containers[1:]
	otherFolder := seed()
	otherFolder.Containers[1].Mounts = []recipe.Mount{{Scratch: "other", Path: "/continuo-bin", ReadOnly: true}}
	otherPath := seed()
	otherPath.Containers[1].Mounts = []recipe.Mount{{Scratch: "continuo-bin", Path: "/bin", ReadOnly: true}}
	otherPath.Containers[1].Command[0] = "/bin/continuo-dbt"
	notTheCopyStep := seed()
	notTheCopyStep.Containers[0].Image = sidecarImage
	for name, r := range map[string]recipe.Recipe{"no copy step": notCopied, "another folder": otherFolder,
		"another mount path": otherPath, "a copy by another image": notTheCopyStep} {
		refusal, refused := workerRules.Policy(r, salesPolicy(t))
		require.True(t, refused, name)
		assert.Contains(t, refusal.Text, "role warehouse may not run `"+r.Containers[len(r.Containers)-1].Command[0], name)
	}
}

// continuo-dbt is a wrapper only while the copy step is the one container
// that writes its folder, in any Job, a fix's included: a Job that runs a
// fix's code skips the shared-folder rule, so another container could
// otherwise write its own program over the copy, and the container with the
// role would run it under a command the file allows.
func TestContinuoDbtIsNoWrapperWhenAnotherContainerWritesItsFolder(t *testing.T) {
	r := task(teamImage, 3600)
	r.Job.Fix = true
	r.Scratch = []string{"continuo-bin"}
	r.Containers = []recipe.Container{
		{Name: "mask-setup", Init: true, Image: continuoDbt, Command: []string{"/mask", "install", "/continuo-bin"},
			Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileNonroot},
		{Name: "overwrite", Init: true, Image: teamImage, Command: []string{"cp", "/evil", "/continuo-bin/continuo-dbt"},
			Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileBase},
		{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
			Command: []string{"/continuo-bin/continuo-dbt", "--", "dbt", "seed"},
			Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}, Profile: recipe.ProfileBase},
	}
	refusal, refused := workerRules.Policy(r, salesPolicy(t))
	require.True(t, refused)
	assert.Equal(t, "role warehouse may not run `/continuo-bin/continuo-dbt -- dbt seed` in docker.io/acme/sales: container dbt-job", refusal.Text)
}

// mask and continuo-dbt are wrappers only while no input is staged into their
// folder: the stage-in step runs after mask-setup, so an input could otherwise
// replace a copy, and the container with the role would run the input under a
// command the file allows.
func TestContinuosProgramsAreNoWrappersWhenAnInputIsStagedIntoTheirFolder(t *testing.T) {
	for _, program := range []string{"mask", "continuo-dbt"} {
		t.Run(program, func(t *testing.T) {
			r := task(teamImage, 3600)
			r.Scratch = []string{"continuo-bin"}
			r.Containers = []recipe.Container{
				maskSetup(),
				{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
					Command: []string{"/continuo-bin/" + program, "--", "dbt", "seed"},
					Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}, Profile: recipe.ProfileBase},
			}
			refusal, refused := workerRules.Policy(r, salesPolicy(t))
			require.False(t, refused, "with no input: %s", refusal.Text)

			r.Inputs = []recipe.File{{ID: "program", Scratch: "continuo-bin", Name: program}}
			refusal, refused = workerRules.Policy(r, salesPolicy(t))
			require.True(t, refused)
			assert.Equal(t, "role warehouse may not run `/continuo-bin/"+program+" -- dbt seed` in docker.io/acme/sales: container dbt-job", refusal.Text)
		})
	}
}

// A folder mounted inside the copy step's folder, over the path where the
// copy step installs continuo-dbt, holds what its own writers wrote there:
// continuo-dbt is a wrapper only when the deepest folder over its path, in
// the copy step and in the container that runs it, is the copy step's own.
func TestContinuoDbtIsNoWrapperUnderAFolderMountedInsideTheCopyStepsFolder(t *testing.T) {
	r := task(teamImage, 3600)
	r.Job.Fix = true
	r.Scratch = []string{"continuo-bin", "evil"}
	r.Containers = []recipe.Container{
		{Name: "mask-setup", Init: true, Image: continuoDbt, Command: []string{"/mask", "install", "/continuo-bin/sub"},
			Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}, {Scratch: "evil", Path: "/continuo-bin/sub", ReadOnly: true}},
			Profile: recipe.ProfileNonroot},
		{Name: "overwrite", Init: true, Image: teamImage, Command: []string{"cp", "/evil", "/x/continuo-dbt"},
			Mounts: []recipe.Mount{{Scratch: "evil", Path: "/x"}}, Profile: recipe.ProfileBase},
		{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
			Command: []string{"/continuo-bin/sub/continuo-dbt", "--", "dbt", "seed"},
			Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true},
				{Scratch: "evil", Path: "/continuo-bin/sub", ReadOnly: true}}, Profile: recipe.ProfileBase},
	}
	refusal, refused := workerRules.Policy(r, salesPolicy(t))
	require.True(t, refused)
	assert.Contains(t, refusal.Text, "role warehouse may not run `/continuo-bin/sub/continuo-dbt -- dbt seed`")
}

// continuo-dbt is no wrapper when a path the rule reads is not a clean path
// (a "." or ".." segment, a doubled or trailing "/"), or when the container
// that runs it mounts two folders at one path: the container runtime resolves
// such paths to another folder than their spelling shows, so the rule cannot
// tell which folder the program lies in, and fails closed.
func TestContinuoDbtIsNoWrapperWherePathsAreNotClean(t *testing.T) {
	base := func() recipe.Recipe {
		r := task(teamImage, 3600)
		r.Job.Fix = true
		r.Scratch = []string{"continuo-bin", "evil"}
		r.Containers = []recipe.Container{
			{Name: "mask-setup", Init: true, Image: continuoDbt, Command: []string{"/mask", "install", "/continuo-bin"},
				Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileNonroot},
			{Name: "overwrite", Init: true, Image: teamImage, Command: []string{"cp", "/evil", "/x/continuo-dbt"},
				Mounts: []recipe.Mount{{Scratch: "evil", Path: "/x"}}, Profile: recipe.ProfileBase},
			{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
				Command: []string{"/continuo-bin/continuo-dbt", "--", "dbt", "seed"},
				Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}, Profile: recipe.ProfileBase},
		}
		return r
	}
	refusal, refused := workerRules.Policy(base(), salesPolicy(t))
	require.False(t, refused, "the clean recipe passes: %s", refusal.Text)

	cases := map[string]func(*recipe.Recipe){
		"a second folder at the same path with a trailing slash": func(r *recipe.Recipe) {
			r.Containers[2].Mounts = append(r.Containers[2].Mounts, recipe.Mount{Scratch: "evil", Path: "/continuo-bin/", ReadOnly: true})
		},
		"a second folder at a path with a dot segment": func(r *recipe.Recipe) {
			r.Containers[2].Mounts = append(r.Containers[2].Mounts, recipe.Mount{Scratch: "evil", Path: "/continuo-bin/.", ReadOnly: true})
		},
		"a second folder at a path with a doubled slash": func(r *recipe.Recipe) {
			r.Containers[2].Mounts = append(r.Containers[2].Mounts, recipe.Mount{Scratch: "evil", Path: "//continuo-bin", ReadOnly: true})
		},
		"an install path that leaves the folder": func(r *recipe.Recipe) {
			r.Containers[0].Command[2] = "/continuo-bin/../evil"
			r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: "evil", Path: "/evil", ReadOnly: true})
			r.Containers[2].Command[0] = "/continuo-bin/../evil/continuo-dbt"
			r.Containers[2].Mounts = append(r.Containers[2].Mounts, recipe.Mount{Scratch: "evil", Path: "/evil", ReadOnly: true})
		},
		"the copy step's folder at a path with a trailing slash": func(r *recipe.Recipe) {
			r.Containers[0].Mounts[0].Path = "/continuo-bin/"
			r.Containers[2].Mounts[0].Path = "/continuo-bin/"
		},
	}
	for name, change := range cases {
		r := base()
		change(&r)
		_, refused := workerRules.Policy(r, salesPolicy(t))
		assert.True(t, refused, name)
	}
}
