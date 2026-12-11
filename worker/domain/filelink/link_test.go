package filelink_test

import (
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var at = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

func parseCache() filelink.Link {
	return filelink.Link{Job: "prod-sales-orders-3f9c2a-a2", Attempt: "3f9c2a7e-attempt", File: "parse-cache",
		CacheKey: "parse-cache/sales/sha256-4be1", Expires: at.Add(75 * time.Minute)}
}

// compiledSQL is a validation's link to its node's compiled SQL, which reaches
// the pod only once it matches the stamp of release rel-42.
func compiledSQL() filelink.Link {
	return filelink.Link{Job: "validate-sales-fct-orders", Attempt: "9d07-attempt", File: "candidate", Expires: at.Add(time.Hour),
		Stamped: true, StampName: recipe.StampName{Release: "rel-42", Path: "compiled/model.sales.fct_orders.sql"}}
}

func signer(t *testing.T) filelink.Signer {
	t.Helper()
	key, err := filelink.NewKey()
	require.NoError(t, err)
	s, err := filelink.NewSigner(key)
	require.NoError(t, err)
	return s
}

// A worker that starts again with the key it kept checks the links it made
// before; a key of the wrong size is refused.
func TestASignerWithTheSameKeyChecksTheLinksOfAnother(t *testing.T) {
	key, err := filelink.NewKey()
	require.NoError(t, err)
	before, err := filelink.NewSigner(key)
	require.NoError(t, err)
	after, err := filelink.NewSigner(key)
	require.NoError(t, err)
	got, err := after.Check(before.Token(parseCache()), at)
	require.NoError(t, err)
	assert.Equal(t, parseCache(), got)
	_, err = filelink.NewSigner(key[:16])
	require.Error(t, err)
}

func TestALinkSaysWhatItWasMadeFor(t *testing.T) {
	s := signer(t)
	for _, l := range []filelink.Link{parseCache(), compiledSQL()} {
		got, err := s.Check(s.Token(l), at)
		require.NoError(t, err)
		assert.Equal(t, l, got)
	}
}

// A pod that drops the stamp its link must match, or names another, holds a
// link the worker refuses.
func TestALinkWhoseStampWasChangedIsRefused(t *testing.T) {
	s := signer(t)
	_, sig, _ := strings.Cut(s.Token(compiledSQL()), ".")
	for name, change := range map[string]func(*filelink.Link){
		"no check":      func(l *filelink.Link) { l.Stamped = false },
		"other release": func(l *filelink.Link) { l.StampName.Release = "rel-41" },
	} {
		l := compiledSQL()
		change(&l)
		body, _, _ := strings.Cut(s.Token(l), ".")
		_, err := s.Check(body+"."+sig, at)
		require.ErrorIs(t, err, filelink.ErrRefused, name)
	}
}

func TestALinkWorksUntilItsTimeAndNoLonger(t *testing.T) {
	s := signer(t)
	token := s.Token(parseCache())
	_, err := s.Check(token, at.Add(75*time.Minute-time.Second))
	require.NoError(t, err)
	_, err = s.Check(token, at.Add(75*time.Minute))
	require.ErrorIs(t, err, filelink.ErrExpired)
}

// A pod that changes any field of its link, to reach another Job's file or
// to make it last longer, holds a link the worker refuses.
func TestAChangedLinkIsRefused(t *testing.T) {
	s := signer(t)
	token := s.Token(parseCache())
	other := parseCache()
	other.Job = "prod-sales-customers-7d21e0-a1"
	body, _, _ := strings.Cut(s.Token(other), ".")
	_, sig, _ := strings.Cut(token, ".")
	_, err := s.Check(body+"."+sig, at)
	require.ErrorIs(t, err, filelink.ErrRefused)

	for _, bad := range []string{"", "no-dot", "!!!.???", token + "x"} {
		_, err := s.Check(bad, at)
		require.ErrorIs(t, err, filelink.ErrRefused, bad)
	}
}

// A link of another worker, whose key is its own, is refused.
func TestALinkOfAnotherSignerIsRefused(t *testing.T) {
	_, err := signer(t).Check(signer(t).Token(parseCache()), at)
	require.ErrorIs(t, err, filelink.ErrRefused)
}
