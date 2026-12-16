package recipe_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The extra masking patterns are a JSON list of Go regular expressions; no
// value, or an empty list, is none. A value that is no list of texts, a
// pattern that does not compile and one that matches an empty text are
// refused, for the worker's setting and mask's value alike.
func TestTheExtraMaskingPatternsAreAJSONListOfRegularExpressions(t *testing.T) {
	texts, compiled, err := recipe.ParseMaskPatterns(`["tok-[0-9]+", "key=\\w+"]`)
	require.NoError(t, err)
	assert.Equal(t, []string{"tok-[0-9]+", `key=\w+`}, texts)
	require.Len(t, compiled, 2)
	assert.True(t, compiled[1].MatchString("key=abc"))
	for _, none := range []string{"", "  ", "[]"} {
		texts, compiled, err := recipe.ParseMaskPatterns(none)
		require.NoError(t, err, none)
		assert.Empty(t, texts, none)
		assert.Empty(t, compiled, none)
	}
	for _, bad := range []string{`["("]`, `["x*"]`, `not json`, `[1]`, `"tok"`} {
		_, _, err := recipe.ParseMaskPatterns(bad)
		require.Error(t, err, bad)
	}
}

// The mask-setup step runs mask from the root of continuo's continuo-dbt
// image, installing into the folder it names.
func TestTheMaskSetupStepRunsMaskInstall(t *testing.T) {
	assert.Equal(t, []string{"/mask", "install", "/continuo-bin"}, recipe.MaskInstallCommand("/continuo-bin"))
}
