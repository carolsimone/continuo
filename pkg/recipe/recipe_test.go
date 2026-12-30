package recipe_test

import (
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dbtRun() recipe.Recipe {
	r := plainDbtRun()
	r.Inputs = []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
		CacheKey: "parse-cache/svc/sha256-4be1", StampName: recipe.StampName{Path: "parse-cache/svc/sha256-4be1/partial_parse.msgpack"}}}
	return r
}

// compile is a recipe whose one container writes the release's manifest and
// its compiled code archive, both stamped as files of release rel-1.
func compile() recipe.Recipe {
	r := plainDbtRun()
	r.Job.Kind, r.Job.Fix = recipe.KindCompile, true
	r.Outputs = []recipe.File{
		{ID: "manifest", Scratch: "dbt-logs", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "manifest.json"}},
		{ID: "compiled-code", Scratch: "dbt-logs", Name: "compiled-code.tar", Archive: true,
			StampName: recipe.StampName{Release: "rel-1", Path: "compiled"}},
	}
	return r
}

func plainDbtRun() recipe.Recipe {
	return recipe.Recipe{
		Version: recipe.Version,
		Job: recipe.Job{
			Name: "prod-svc-analytics-orders-abc456", Kind: recipe.KindTask, Project: "svc",
			Labels:                map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "2"},
			MachineTimeoutSeconds: 3600, StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true,
			SizeGroup: model.SizeGroupDbt,
		},
		Scratch: []string{"parse-cache", "dbt-logs", "tmp-dbt-job"},
		Containers: []recipe.Container{{
			Name: "dbt-job", Image: "acme/svc@sha256:4be1", Command: []string{"dbt", "run", "--select", "orders"},
			Env: []recipe.EnvVar{{Name: "TASK_ID", Value: "t-1"}, {Name: "DBT_LOG_PATH", Value: "/dbt-logs"}},
			Roles: []recipe.Role{{Name: model.SecretRoleAPISecret, Secret: "continuo-api-fx"}, {Name: model.SecretRoleWarehouse},
				{Name: model.SecretRoleCSVSource}},
			Mounts: []recipe.Mount{{Scratch: "parse-cache", Path: "/app/target"}, {Scratch: "dbt-logs", Path: "/dbt-logs"},
				{Scratch: "tmp-dbt-job", Path: "/tmp"}},
			Profile: recipe.ProfileBase,
		}},
	}
}

func TestARecipeOfOneMainContainerIsFollowable(t *testing.T) {
	require.NoError(t, dbtRun().Check())
	assert.Equal(t, "dbt-job", dbtRun().Main().Name)
	require.NoError(t, compile().Check(), "a fix's compile whose outputs, an archive among them, are each stamped")
}

// An output may name no stamp name: the worker hands it over with no stamp,
// as a file no container with a secret role may read as stamped.
func TestAnOutputThatNamesNoStampNameIsFollowable(t *testing.T) {
	r := compile()
	r.Outputs = append(r.Outputs, recipe.File{ID: "compile-extras", Scratch: "dbt-logs", Name: "compile-extras.json"})
	require.NoError(t, r.Check())
}

// A member of an archive is stamped under the archive's stamp name, with the
// member's name after its path: the name a validation's recipe gives the
// node's compiled SQL that the compile's archive held.
func TestAMemberOfAnArchiveIsStampedUnderTheArchivesName(t *testing.T) {
	archive := recipe.StampName{Release: "rel-1", Path: "compiled"}
	assert.Equal(t, recipe.StampName{Release: "rel-1", Path: "compiled/model.sales.fct_orders.sql"},
		archive.Member("model.sales.fct_orders.sql"))
	assert.True(t, archive.Named())
	assert.False(t, recipe.StampName{}.Named(), "a file with no stamp path is one continuo's side wrote")
	assert.Equal(t, "release rel-1, path compiled", archive.String())
	assert.Equal(t, "path sales/parse-cache/sha256-4be1/partial_parse.msgpack",
		recipe.StampName{Path: "sales/parse-cache/sha256-4be1/partial_parse.msgpack"}.String(), "a file of no release")
}

// Check names what makes a recipe one the worker cannot follow.
func TestCheckRefusesWhatTheWorkerCannotFollow(t *testing.T) {
	for name, change := range map[string]func(*recipe.Recipe){
		"another version":     func(r *recipe.Recipe) { r.Version = 99 },
		"no job name":         func(r *recipe.Recipe) { r.Job.Name = "" },
		"no main container":   func(r *recipe.Recipe) { r.Containers[0].Init = true },
		"two main containers": func(r *recipe.Recipe) { r.Containers = append(r.Containers, r.Containers[0]) },
		"an init after the main": func(r *recipe.Recipe) {
			r.Containers = append(r.Containers, recipe.Container{Name: "late", Init: true, Image: "x", Profile: recipe.ProfileNonroot})
		},
		"a container with no name": func(r *recipe.Recipe) { r.Containers[0].Name = "" },
		"two containers of a name": func(r *recipe.Recipe) {
			r.Containers = append([]recipe.Container{{Name: "dbt-job", Init: true, Image: "x", Profile: recipe.ProfileNonroot}}, r.Containers...)
		},
		"a container with no image":       func(r *recipe.Recipe) { r.Containers[0].Image = "" },
		"an unknown profile":              func(r *recipe.Recipe) { r.Containers[0].Profile = "privileged" },
		"a mount of no scratch folder":    func(r *recipe.Recipe) { r.Containers[0].Mounts[0].Scratch = "elsewhere" },
		"a relative mount path":           func(r *recipe.Recipe) { r.Containers[0].Mounts[0].Path = "target" },
		"a scratch folder twice":          func(r *recipe.Recipe) { r.Scratch = append(r.Scratch, "dbt-logs") },
		"a reserved label":                func(r *recipe.Recipe) { r.Job.Labels[recipe.WorkerLabel] = "w" },
		"the Job network label":           func(r *recipe.Recipe) { r.Job.Labels[recipe.JobNetworkLabel] = "w" },
		"no deadline":                     func(r *recipe.Recipe) { r.Job.DeadlineSeconds = 0 },
		"no start timeout":                func(r *recipe.Recipe) { r.Job.StartTimeoutSeconds = 0 },
		"the version before secret roles": func(r *recipe.Recipe) { r.Version = 1 },
		"an unknown secret role": func(r *recipe.Recipe) {
			r.Containers[0].Roles = append(r.Containers[0].Roles, recipe.Role{Name: "admin"})
		},
		"an api_secret that names no Secret": func(r *recipe.Recipe) { r.Containers[0].Roles[0].Secret = "" },
		"an api_secret outside continuo-api-": func(r *recipe.Recipe) {
			r.Containers[0].Roles[0].Secret = "continuo-warehouse"
		},
		"a Secret named for a role that is no api_secret": func(r *recipe.Recipe) {
			r.Containers[0].Roles[1].Secret = "continuo-api-root"
		},
		"a role twice in a container": func(r *recipe.Recipe) {
			r.Containers[0].Roles = append(r.Containers[0].Roles, recipe.Role{Name: model.SecretRoleWarehouse})
		},
		"secret roles on a Job of no project":    func(r *recipe.Recipe) { r.Job.Project = "" },
		"a container named as the stage-in step": func(r *recipe.Recipe) { r.Containers[0].Name = recipe.StageInContainer },
		"a scratch folder named as the worker's Secret volumes": func(r *recipe.Recipe) {
			r.Scratch = append(r.Scratch, recipe.SecretVolumePrefix+"0")
		},
		"a mount over the Secrets mask reads": func(r *recipe.Recipe) {
			r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: "dbt-logs", Path: recipe.SecretsRoot + "/warehouse"})
		},
		"a mount over the Secrets' folder itself": func(r *recipe.Recipe) {
			r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: "dbt-logs", Path: recipe.SecretsRoot})
		},
		"a scratch folder named as the pod token's volume": func(r *recipe.Recipe) {
			r.Scratch = append(r.Scratch, recipe.PodTokenVolume)
		},
		"a mount over the pod token's folder": func(r *recipe.Recipe) {
			r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: "dbt-logs", Path: "/continuo/pod-token/"})
		},
		"a mount in the pod token's folder": func(r *recipe.Recipe) {
			r.Containers[0].Mounts = append(r.Containers[0].Mounts, recipe.Mount{Scratch: "dbt-logs", Path: "/continuo/pod-token/token"})
		},
		"the extra masking patterns, which the worker sets": func(r *recipe.Recipe) {
			r.Containers[0].Env = append(r.Containers[0].Env, recipe.EnvVar{Name: recipe.MaskPatternsEnv, Value: "[]"})
		},
		"the telemetry port's address": func(r *recipe.Recipe) {
			r.Containers[0].Env = append(r.Containers[0].Env, recipe.EnvVar{Name: recipe.TelemetryURLEnv, Value: "http://elsewhere:4318"})
		},
		"a container named as the stage-out step": func(r *recipe.Recipe) {
			r.Containers[0].Name = recipe.StageOutContainer
		},
		"a file id that is no plain word": func(r *recipe.Recipe) { r.Inputs[0].ID = "Parse_Cache" },
		"two files of one id": func(r *recipe.Recipe) {
			r.Outputs = []recipe.File{{ID: "parse-cache", Scratch: "dbt-logs", Name: "x", StampName: recipe.StampName{Path: "x"}}}
		},
		"a file in no scratch folder": func(r *recipe.Recipe) { r.Inputs[0].Scratch = "elsewhere" },
		"a file named as a path":      func(r *recipe.Recipe) { r.Inputs[0].Name = "../partial_parse.msgpack" },
		"a file with no name":         func(r *recipe.Recipe) { r.Inputs[0].Name = "" },
		"two files at one place": func(r *recipe.Recipe) {
			r.Outputs = []recipe.File{{ID: "copy", Scratch: "parse-cache", Name: "partial_parse.msgpack", StampName: recipe.StampName{Path: "copy"}}}
		},
		"an output with a cache key": func(r *recipe.Recipe) {
			r.Outputs = []recipe.File{{ID: "m", Scratch: "dbt-logs", Name: "m.json", CacheKey: "k", StampName: recipe.StampName{Path: "m.json"}}}
		},
		"a cache key that is too long":  func(r *recipe.Recipe) { r.Inputs[0].CacheKey = strings.Repeat("k", recipe.MaxCacheKeyBytes+1) },
		"an input marked as an archive": func(r *recipe.Recipe) { r.Inputs[0].Archive = true },
		"a stamp release with no path": func(r *recipe.Recipe) {
			r.Inputs[0].StampName = recipe.StampName{Release: "rel-1"}
		},
		"a stamp path that is too long": func(r *recipe.Recipe) {
			r.Inputs[0].StampName.Path = strings.Repeat("p", recipe.MaxStampNameBytes+1)
		},
		"a stamp release that is too long": func(r *recipe.Recipe) {
			r.Inputs[0].StampName.Release = strings.Repeat("r", recipe.MaxStampNameBytes+1)
		},
		"a stamp path with a control character": func(r *recipe.Recipe) { r.Inputs[0].StampName.Path = "compiled/a\nb.sql" },
	} {
		t.Run(name, func(t *testing.T) {
			r := dbtRun()
			change(&r)
			assert.Error(t, r.Check())
		})
	}
}

func TestARecipeSurvivesItsJSONForm(t *testing.T) {
	for _, r := range []recipe.Recipe{dbtRun(), compile()} {
		raw, err := recipe.Encode(r)
		require.NoError(t, err)
		back, err := recipe.Decode(raw)
		require.NoError(t, err)
		assert.Equal(t, r, back)
	}
}

// A recipe whose Job has no wait for a machine of its own is written without
// one, as a recipe of an execution-controller that does not know the field is:
// both read as no machine timeout.
func TestARecipeWithNoMachineTimeoutLeavesItOut(t *testing.T) {
	r := dbtRun()
	r.Job.MachineTimeoutSeconds = 0
	raw, err := recipe.Encode(r)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "machine_timeout_seconds")
	back, err := recipe.Decode(raw)
	require.NoError(t, err)
	assert.Zero(t, back.Job.MachineTimeoutSeconds)
}

func TestAStoredRecipeKeepsTheSizeItsTeamAsksFor(t *testing.T) {
	r := dbtRun()
	r.Job.Asked = model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 2500}
	raw, err := recipe.Encode(r)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"asked_memory_bytes": 8589934592`)
	assert.Contains(t, string(raw), `"asked_cpu_millicores": 2500`)
	back, err := recipe.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, r.Job.Asked, back.Job.Asked)

	r.Job.Asked = model.JobAmounts{}
	raw, err = recipe.Encode(r)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "asked_")
}

// How many attempts of the task were killed for their memory before this one is
// stored with the recipe; a recipe with none names nothing, so a worker that
// does not know the field reads the recipe it always read.
func TestAStoredRecipeKeepsTheMemoryKillsBeforeIt(t *testing.T) {
	r := dbtRun()
	r.Job.MemoryKills = 2
	raw, err := recipe.Encode(r)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"memory_kills": 2`)
	back, err := recipe.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, int32(2), back.Job.MemoryKills)

	r.Job.MemoryKills = 0
	raw, err = recipe.Encode(r)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "memory_kills")
}

// A stored recipe that names no size group, as one an execution-controller
// that does not know the field wrote, reads as one with none, which the worker
// runs with its default Job size.
func TestAStoredRecipeWithoutASizeGroupReadsAsOneWithNone(t *testing.T) {
	r := dbtRun()
	r.Job.SizeGroup = ""
	raw, err := recipe.Encode(r)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "size_group")
	back, err := recipe.Decode(raw)
	require.NoError(t, err)
	assert.Empty(t, back.Job.SizeGroup)
	require.NoError(t, back.Check())
}

// A Job may exist for its longest wait for a machine and its deadline
// together.
func TestAJobMayExistForItsMachineTimeoutAndItsDeadline(t *testing.T) {
	assert.Equal(t, 90*time.Second, recipe.Job{MachineTimeoutSeconds: 60, StartTimeoutSeconds: 20, DeadlineSeconds: 30}.Lifetime())
	assert.Equal(t, 30*time.Second, recipe.Job{StartTimeoutSeconds: 20, DeadlineSeconds: 30}.Lifetime())
}

func TestDecodeRefusesTextThatIsNoRecipe(t *testing.T) {
	_, err := recipe.Decode([]byte(`{"version": "one"}`))
	assert.Error(t, err)
}

// Two api_secret roles of different Secrets are two roles, and a Job whose
// containers name no role needs no project.
func TestRolesNameTheirSecretOnlyForAnAPISecret(t *testing.T) {
	r := dbtRun()
	r.Containers[0].Roles = append(r.Containers[0].Roles, recipe.Role{Name: model.SecretRoleAPISecret, Secret: "continuo-api-github"})
	require.NoError(t, r.Check())

	r = dbtRun()
	r.Job.Project = ""
	r.Containers[0].Roles = nil
	require.NoError(t, r.Check())
}

func TestARoleReadsAsItsNameAndItsSecret(t *testing.T) {
	assert.Equal(t, "warehouse_verify", recipe.Role{Name: model.SecretRoleWarehouseVerify}.String())
	assert.Equal(t, "api_secret continuo-api-fx", recipe.Role{Name: model.SecretRoleAPISecret, Secret: "continuo-api-fx"}.String())
}
