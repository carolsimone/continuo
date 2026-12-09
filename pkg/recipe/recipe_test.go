package recipe_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dbtRun() recipe.Recipe {
	return recipe.Recipe{
		Version: recipe.Version,
		Job: recipe.Job{
			Name: "prod-svc-analytics-orders-abc456", Kind: recipe.KindTask,
			Labels:              map[string]string{"app": "dbt-job", "task-id": "t-1", "attempt": "2"},
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true,
		},
		Scratch: []string{"parse-cache", "dbt-logs", "tmp-dbt-job"},
		Containers: []recipe.Container{{
			Name: "dbt-job", Image: "acme/svc@sha256:4be1", Command: []string{"dbt", "run", "--select", "orders"},
			Env:        []recipe.EnvVar{{Name: "TASK_ID", Value: "t-1"}, {Name: "DBT_LOG_PATH", Value: "/dbt-logs"}},
			Secrets:    []string{"continuo-warehouse"},
			SecretKeys: []recipe.SecretKey{{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "access-key-id"}}, //nolint:gosec // G101: names of a Secret and its key, not a value
			Mounts: []recipe.Mount{{Scratch: "parse-cache", Path: "/app/target"}, {Scratch: "dbt-logs", Path: "/dbt-logs"},
				{Scratch: "tmp-dbt-job", Path: "/tmp"}},
			Profile: recipe.ProfileBase,
		}},
	}
}

func TestARecipeOfOneMainContainerIsFollowable(t *testing.T) {
	require.NoError(t, dbtRun().Check())
	assert.Equal(t, "dbt-job", dbtRun().Main().Name)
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
		"a container with no image":     func(r *recipe.Recipe) { r.Containers[0].Image = "" },
		"an unknown profile":            func(r *recipe.Recipe) { r.Containers[0].Profile = "privileged" },
		"a mount of no scratch folder":  func(r *recipe.Recipe) { r.Containers[0].Mounts[0].Scratch = "elsewhere" },
		"a relative mount path":         func(r *recipe.Recipe) { r.Containers[0].Mounts[0].Path = "target" },
		"a scratch folder twice":        func(r *recipe.Recipe) { r.Scratch = append(r.Scratch, "dbt-logs") },
		"a reserved label":              func(r *recipe.Recipe) { r.Job.Labels[recipe.WorkerLabel] = "w" },
		"no deadline":                   func(r *recipe.Recipe) { r.Job.DeadlineSeconds = 0 },
		"no start timeout":              func(r *recipe.Recipe) { r.Job.StartTimeoutSeconds = 0 },
		"a secret key with no env name": func(r *recipe.Recipe) { r.Containers[0].SecretKeys[0].Env = "" },
		"a secret key with no Secret":   func(r *recipe.Recipe) { r.Containers[0].SecretKeys[0].Secret = "" },
		"a secret key with no key":      func(r *recipe.Recipe) { r.Containers[0].SecretKeys[0].Key = "" },
		"a secret key named as a plain value": func(r *recipe.Recipe) {
			r.Containers[0].SecretKeys[0].Env = "TASK_ID"
		},
		"two secret keys of one name": func(r *recipe.Recipe) {
			r.Containers[0].SecretKeys = append(r.Containers[0].SecretKeys, r.Containers[0].SecretKeys[0])
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := dbtRun()
			change(&r)
			assert.Error(t, r.Check())
		})
	}
}

func TestARecipeSurvivesItsJSONForm(t *testing.T) {
	raw, err := recipe.Encode(dbtRun())
	require.NoError(t, err)
	back, err := recipe.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, dbtRun(), back)
}

func TestDecodeRefusesTextThatIsNoRecipe(t *testing.T) {
	_, err := recipe.Decode([]byte(`{"version": "one"}`))
	assert.Error(t, err)
}
