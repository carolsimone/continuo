package filelink_test

import (
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var at = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

func parseCache() filelink.Link {
	return filelink.Link{Job: "prod-sales-orders-3f9c2a-a2", Attempt: "3f9c2a7e-attempt", File: "parse-cache",
		CacheKey: "parse-cache/sales/sha256-4be1", Expires: at.Add(75 * time.Minute)}
}

func signer(t *testing.T) filelink.Signer {
	t.Helper()
	s, err := filelink.NewSigner()
	require.NoError(t, err)
	return s
}

func TestALinkSaysWhatItWasMadeFor(t *testing.T) {
	s := signer(t)
	got, err := s.Check(s.Token(parseCache()), at)
	require.NoError(t, err)
	assert.Equal(t, parseCache(), got)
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

// A link of another worker, or of this worker before it started again,
// is refused: each signer makes its own random key.
func TestALinkOfAnotherSignerIsRefused(t *testing.T) {
	_, err := signer(t).Check(signer(t).Token(parseCache()), at)
	require.ErrorIs(t, err, filelink.ErrRefused)
}
