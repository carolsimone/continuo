package redis

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A validation or seed-build request names the project the release check
// releases, whose roles every Job of the leg runs with, whichever project
// each node belongs to, and marks a fix's release check; a request that names
// no releasing project is refused, since no Job of it could name a login.
func TestALegRequestCarriesTheReleasingProjectAndTheFixMark(t *testing.T) {
	v := validationPayload()
	v["project"], v["fix"] = "shop", true
	evt, err := ParseValidationRequested(validationMsg(t, v, ""))
	require.NoError(t, err)
	assert.Equal(t, "shop", evt.Project)
	assert.True(t, evt.Fix)

	evt, err = ParseValidationRequested(validationMsg(t, validationPayload(), ""))
	require.NoError(t, err)
	assert.False(t, evt.Fix, "a candidate release's check is no fix")

	v = validationPayload()
	delete(v, "project")
	_, err = ParseValidationRequested(validationMsg(t, v, ""))
	assert.ErrorContains(t, err, "missing project")

	s := seedBuildPayload()
	s["project"], s["fix"] = "shop", true
	seed, err := ParseSeedBuildRequested(seedBuildMsg(t, s, ""))
	require.NoError(t, err)
	assert.Equal(t, "shop", seed.Project)
	assert.True(t, seed.Fix)

	s = seedBuildPayload()
	delete(s, "project")
	_, err = ParseSeedBuildRequested(seedBuildMsg(t, s, ""))
	assert.ErrorContains(t, err, "missing project")

	c := compileRequestedPayload()
	c["fix"] = true
	compile, err := ParseCompileRequested(compileRequestedMsg(t, c, ""))
	require.NoError(t, err)
	assert.True(t, compile.Fix)
	compile, err = ParseCompileRequested(compileRequestedMsg(t, compileRequestedPayload(), ""))
	require.NoError(t, err)
	assert.False(t, compile.Fix)
}
