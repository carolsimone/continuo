package k8sjobs_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden Jobs under testdata")

// goldenRecipeDir holds the golden recipes execution-controller's tests
// write, <case>.recipe.json, one for each kind of Job the worker runs;
// goldenJobDir holds the Job the worker builds from each, <case>.job.json.
const (
	goldenRecipeDir = "../../../pkg/recipe/testdata/"
	goldenJobDir    = "testdata/"
)

// goldenImage and goldenFileURL are the worker's image and the address of its
// file port, which its stage steps run from and reach.
const (
	goldenImage   = "ghcr.io/carolsimone/worker@sha256:77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1c0ffee77a1"
	goldenFileURL = "http://worker-files.continuo:8098"
)

// goldenContinuoDbt and goldenRuntime are continuo's own images the golden
// recipes name: continuo-dbt's, whose install step is the worker's own copy
// of the program, and the runtime's, which reads a file continuo's side wrote
// only as data.
const (
	goldenContinuoDbt = "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41"
	goldenRuntime     = "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07"
)

// goldenNow is when the golden Jobs are created, goldenAttempt the attempt
// and goldenIntent the Run intent each one is created for.
var goldenNow = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

const (
	goldenAttempt = "3f9c2a7e-attempt"
	goldenIntent  = 1041
)

// goldenLinkKey is the key the golden Jobs' file links are signed with:
// fixed, so each link's token, and with it each golden Job, is the same on
// every run.
var goldenLinkKey = bytes.Repeat([]byte{0x2a}, filelink.KeyBytes)

func goldenSettings(t testing.TB) k8sjobs.Settings {
	t.Helper()
	links, err := filelink.NewSigner(goldenLinkKey)
	require.NoError(t, err)
	return k8sjobs.Settings{Namespace: "continuo-jobs", WorkerID: "worker", JobServiceAccount: "continuo-job",
		Steps: k8sjobs.Steps{Image: goldenImage, URL: goldenFileURL, Links: links},
		Rules: rules.Rules{ContinuoDbt: goldenContinuoDbt, ContinuoImages: []string{goldenRuntime}}}
}

// goldenCases are the names of the golden recipes: every <case>.recipe.json
// of goldenRecipeDir.
func goldenCases(t testing.TB) []string {
	t.Helper()
	paths, err := filepath.Glob(goldenRecipeDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no golden recipe in %s", goldenRecipeDir)
	cases := make([]string, 0, len(paths))
	for _, p := range paths {
		cases = append(cases, strings.TrimSuffix(filepath.Base(p), ".recipe.json"))
	}
	return cases
}

func readGoldenRecipe(t testing.TB, name string) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenRecipeDir + name + ".recipe.json") //nolint:gosec // G304: one of the golden recipes execution-controller's tests write.
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// The Job the worker builds from each golden recipe is its golden Job: the
// recipe's containers and scratch folders, the worker's stage-in step first
// when the recipe names inputs and its stage-out step last when it names
// outputs, the worker's label and notes, and the Restricted settings of each
// container's profile. Run the test with -update to write the golden Jobs
// again, and review the change.
func TestTheJobOfEachGoldenRecipeIsItsGoldenJob(t *testing.T) {
	for _, name := range goldenCases(t) {
		t.Run(name, func(t *testing.T) {
			job := k8sjobs.JobOf(goldenSettings(t), readGoldenRecipe(t, name), goldenAttempt, goldenIntent, goldenNow)
			got, err := json.MarshalIndent(job, "", "  ")
			require.NoError(t, err)
			got = append(got, '\n')

			path := goldenJobDir + name + ".job.json"
			if *updateGolden {
				require.NoError(t, os.MkdirAll(goldenJobDir, 0o750))
				require.NoError(t, os.WriteFile(path, got, 0o600))
			}
			want, err := os.ReadFile(path) //nolint:gosec // G304: one of this test's own golden files.
			require.NoError(t, err, "run the test with -update to write %s", path)
			assert.Equal(t, string(want), string(got), "%s differs; run the test with -update and review the change", path)
		})
	}
}
