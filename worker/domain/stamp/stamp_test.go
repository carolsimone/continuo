package stamp_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func stamper(t *testing.T, key byte, tenant string) stamp.Stamper {
	t.Helper()
	s, err := stamp.NewStamper(bytes.Repeat([]byte{key}, stamp.KeyBytes), tenant)
	require.NoError(t, err)
	return s
}

func stampOf(t *testing.T, s stamp.Stamper, name recipe.StampName, body string) string {
	t.Helper()
	got, err := s.Make(name, strings.NewReader(body))
	require.NoError(t, err)
	return got
}

var compiled = recipe.StampName{Release: "rel-42", Path: "compiled/model.sales.fct_orders.sql"}

// A stamp covers the file's bytes, the worker's tenant, the file's release
// and its path, with the worker's key: the same five give the same stamp, and
// changing any one of them gives another.
func TestAStampCoversTheBytesTheTenantTheReleaseAndThePath(t *testing.T) {
	acme := stamper(t, 1, "acme")
	want := stampOf(t, acme, compiled, "select 1")
	assert.Len(t, want, 64, "HMAC-SHA256 in lowercase hex")
	assert.Equal(t, want, stampOf(t, stamper(t, 1, "acme"), compiled, "select 1"))

	for name, other := range map[string]string{
		"other bytes":   stampOf(t, acme, compiled, "select 2"),
		"other tenant":  stampOf(t, stamper(t, 1, "globex"), compiled, "select 1"),
		"other release": stampOf(t, acme, recipe.StampName{Release: "rel-41", Path: compiled.Path}, "select 1"),
		"other path":    stampOf(t, acme, recipe.StampName{Release: "rel-42", Path: "compiled/model.sales.dim.sql"}, "select 1"),
		"other key":     stampOf(t, stamper(t, 2, "acme"), compiled, "select 1"),
	} {
		assert.NotEqual(t, want, other, name)
	}
	assert.NotEqual(t, stampOf(t, acme, recipe.StampName{Release: "a", Path: "bc"}, "x"),
		stampOf(t, acme, recipe.StampName{Release: "ab", Path: "c"}, "x"), "no part of the name can be read as another")
}

func TestAStampMatchesOnlyTheFileItWasMadeOf(t *testing.T) {
	acme := stamper(t, 1, "acme")
	made := stampOf(t, acme, compiled, "select 1")
	for name, c := range map[string]struct {
		name  recipe.StampName
		stamp string
		body  string
		want  bool
	}{
		"the file it was made of":       {compiled, made, "select 1", true},
		"the file changed":              {compiled, made, "select 1; drop table orders", false},
		"a file of release r41 for r42": {recipe.StampName{Release: "rel-41", Path: compiled.Path}, made, "select 1", false},
		"no stamp":                      {compiled, "", "select 1", false},
		"no hex":                        {compiled, strings.Repeat("z", 64), "select 1", false},
		"in capitals":                   {compiled, strings.ToUpper(made), "select 1", false},
	} {
		ok, err := acme.Matches(c.name, c.stamp, strings.NewReader(c.body))
		require.NoError(t, err, name)
		assert.Equal(t, c.want, ok, name)
	}
}

func TestAStamperNeedsAKeyOfItsSizeAndATenant(t *testing.T) {
	_, err := stamp.NewStamper([]byte("short"), "acme")
	require.Error(t, err)
	_, err = stamp.NewStamper(bytes.Repeat([]byte{1}, stamp.KeyBytes), "")
	require.Error(t, err)
	key, err := stamp.NewKey()
	require.NoError(t, err)
	assert.Len(t, key, stamp.KeyBytes)
	other, err := stamp.NewKey()
	require.NoError(t, err)
	assert.NotEqual(t, key, other, "each key is made at random")
}

// The keyring holds the worker's stamper, which a registration replaces:
// until the worker knows its key and tenant it holds none, and it holds none
// again once cleared.
func TestTheKeyringHoldsTheLatestStamper(t *testing.T) {
	var ring stamp.Keyring
	_, ok := ring.Stamper()
	assert.False(t, ok, "no stamper before the worker loaded its identity")

	first := stamper(t, 1, "acme")
	ring.Set(first)
	got, ok := ring.Stamper()
	require.True(t, ok)
	assert.True(t, got.Equal(first))

	ring.Set(stamper(t, 2, "acme"))
	got, _ = ring.Stamper()
	assert.False(t, got.Equal(first), "a registration's new key replaces the old one")

	ring.Clear()
	_, ok = ring.Stamper()
	assert.False(t, ok, "an identity it cannot stamp with leaves the worker no stamper")
}

// A stamp has the shape execution-controller takes for one: it refuses a
// delivery whose stamps do not.
func TestAStampHasTheShapeExecutionControllerTakes(t *testing.T) {
	made, err := stamper(t, 1, "acme").Make(recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}, strings.NewReader("{}"))
	require.NoError(t, err)
	assert.True(t, workerprotocol.IsStamp(made), made)
}
