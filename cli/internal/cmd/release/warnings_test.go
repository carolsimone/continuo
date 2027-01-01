package release

import (
	"encoding/json"
	"io"
	"testing"

	"github.com/carolsimone/continuo/cli/internal/config"
	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const totalHasNoSize = "by_country.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."

// twoReleases holds a release with two warnings, rel-a1b2c3d-201, and one with none, rel-a.
func twoReleases() *fakeReleaseClient {
	return &fakeReleaseClient{warnings: []*releasev1.GetReleaseWarningsResponse{
		{ReleaseId: "rel-a", Status: "validating"},
		{ReleaseId: "rel-a1b2c3d-201", Status: "promoted", Warnings: []*releasev1.ReleaseWarning{
			{NodeId: "sales.by_country", Message: totalHasNoSize},
			{NodeId: "sales.invoices", Message: "invoices.code: the SQL gives text with no size"},
		}},
	}}
}

func TestWarnings_PrintsTheReleasesWarnings(t *testing.T) {
	out, _, code := run(t, NewWarningsCommand, &config.Config{}, twoReleases(), "rel-a1b2c3d-201")
	require.Equal(t, 0, code)
	assert.JSONEq(t, `{"release_id":"rel-a1b2c3d-201","status":"promoted","warnings":[
		{"node_id":"sales.by_country","message":"`+totalHasNoSize+`"},
		{"node_id":"sales.invoices","message":"invoices.code: the SQL gives text with no size"}]}`, string(out))
}

func TestWarnings_NoWarningsEncodesAnEmptyList(t *testing.T) {
	out, _, code := run(t, NewWarningsCommand, &config.Config{}, twoReleases(), "rel-a")
	require.Equal(t, 0, code)
	assert.JSONEq(t, `{"release_id":"rel-a","status":"validating","warnings":[]}`, string(out))
}

func TestWarnings_HumanPrintsOneLinePerWarningOnStderr(t *testing.T) {
	out, errOut, code := run(t, NewWarningsCommand, &config.Config{Human: true}, twoReleases(), "rel-a1b2c3d-201")
	require.Equal(t, 0, code)
	assert.Empty(t, out)
	assert.Contains(t, errOut, "rel-a1b2c3d-201  promoted  2 warnings")
	assert.Contains(t, errOut, "sales.by_country  "+totalHasNoSize)
	assert.Contains(t, errOut, "sales.invoices  invoices.code: the SQL gives text with no size")
}

func TestWarnings_OutputSchemaMatchesEmittedKeys(t *testing.T) {
	out, _, _ := run(t, NewWarningsCommand, &config.Config{}, twoReleases(), "rel-a1b2c3d-201")
	var emitted, schema map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(out, &emitted))
	cmd := NewWarningsCommand(nil, &config.Config{}, io.Discard, io.Discard)
	require.NoError(t, json.Unmarshal([]byte(cmd.Annotations["output_schema"]), &schema))
	assert.ElementsMatch(t, mapKeys(emitted), mapKeys(schema))
	assert.NotContains(t, cmd.Annotations, "mutating", "release warnings only reads")
}
