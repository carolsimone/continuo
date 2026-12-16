package recipes

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every golden recipe, one of each kind the builder writes, runs each
// container that carries a secret role under mask, from the continuo-bin
// folder the mask-setup init container fills first, and leaves every other
// container as it is: a secret the command prints never leaves the pod.
func TestEveryGoldenRecipeRunsEachContainerWithASecretUnderMask(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(goldenDir, "*.recipe.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			raw, err := os.ReadFile(path) //nolint:gosec // G304: one of this package's golden files.
			require.NoError(t, err)
			r, err := recipe.Decode(raw)
			require.NoError(t, err)
			withRole := slices.ContainsFunc(r.Containers, func(c recipe.Container) bool { return len(c.Roles) > 0 })
			if !withRole {
				assert.NotContains(t, containerNames(r.Containers), recipe.MaskSetupContainer)
				return
			}
			setup := r.Containers[0]
			assert.Equal(t, recipe.MaskSetupContainer, setup.Name, "mask-setup runs first")
			assert.True(t, setup.Init)
			assert.Equal(t, []string{"/mask", "install", "/continuo-bin"}, setup.Command)
			assert.Empty(t, setup.Roles, "the setup step gets no secret")
			assert.Contains(t, mountsOf(setup), "continuo-bin /continuo-bin")
			for _, c := range r.Containers[1:] {
				if len(c.Roles) == 0 {
					assert.NotEqual(t, "/continuo-bin/mask", firstWord(c.Command), "%s carries no secret and runs without mask", c.Name)
					continue
				}
				require.GreaterOrEqual(t, len(c.Command), 3, c.Name)
				assert.Equal(t, []string{"/continuo-bin/mask", "--"}, c.Command[:2], c.Name)
				assert.Contains(t, mountsOf(c), "continuo-bin /continuo-bin ro", c.Name)
			}
		})
	}
}

func firstWord(command []string) string {
	if len(command) == 0 {
		return ""
	}
	return command[0]
}
