package handlers_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReceiveCandidate_PersistsAsReceived(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusReceived, r.Status())
	assert.Equal(t, "svc-a", r.ChangedProject())
	assert.Equal(t, map[string]string{"svc-a": "sha-a"}, r.ImageTags())
}

// A release that names its image's digest stores it beside the tag.
func TestReceiveCandidate_StoresTheImageDigest(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.ImageDigest = "sha256:2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f"
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, release.Image{Tag: "sha-a", Digest: "sha256:2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f"}, r.Image("svc-a"))
}

// A digest that is not sha256: followed by 64 lowercase hex digits is the
// caller's mistake, refused before anything is stored.
func TestReceiveCandidate_RefusesAMalformedImageDigest(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.ImageDigest = "sha256:ABC"
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	require.ErrorIs(t, err, handlers.ErrInvalidCandidate)
	assert.ErrorContains(t, err, `image_digest "sha256:ABC" is not an image digest`)
	_, gerr := store.GetRelease("rA")
	assert.Error(t, gerr, "nothing is stored")
}

func TestReceiveCandidate_IsIdempotentOnReleaseID(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusReceived, r.Status())
}

func TestReceiveCandidate_RejectsEmptyReleaseID(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.ReleaseID = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.Error(t, err)
}

func TestReceiveCandidate_RejectsEmptyProject(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Project = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.Error(t, err)
}

func TestReceiveCandidate_RejectsEmptyImageTag(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.ImageTag = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.Error(t, err)
}

func TestReceiveCandidate_PersistsBootstrapFlag(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Bootstrap = true
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.True(t, r.IsBootstrap())
}

func TestReceiveCandidate_RejectsEmptyRepo(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Repo = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.Error(t, err)
}

func TestReceiveCandidate_RejectsEmptyCommitSHA(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.CommitSHA = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.Error(t, err)
}

func TestReceiveCandidate_DefaultsAbsentKindToDbt(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, release.ManifestKindDbt, r.ManifestKind())
}

func TestReceiveCandidate_PersistsPythonKind(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Kind = "python"
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, release.ManifestKindPython, r.ManifestKind())
}

func TestReceiveCandidate_RejectsUnknownKind(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Kind = "r"
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown manifest kind")
	r, _ := store.GetRelease("rA")
	assert.Nil(t, r, "an invalid kind must not persist a release")
}

func TestReceiveCandidate_ConflictsWithAFix(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, store := newDeps(now)
	store.SeedRelease(releasecheck.NewFix("check-9", "svc-a", release.Image{Tag: "img"}, "rel-0", 1, 1, "", release.ManifestKindDbt, now))
	in := validRelease()
	in.ReleaseID = "check-9"
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	assert.ErrorIs(t, err, handlers.ErrCheckKindConflict)
}

func TestReceiveCandidate_ValidationErrorsWrapErrInvalidCandidate(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	input := validRelease()
	input.ImageTag = ""
	err := handlers.ReceiveCandidate(context.Background(), deps, input)
	require.ErrorIs(t, err, handlers.ErrInvalidCandidate)
	require.ErrorContains(t, err, "image_tag is required")

	input = validRelease()
	input.Kind = "yaml"
	require.ErrorIs(t, handlers.ReceiveCandidate(context.Background(), deps, input), handlers.ErrInvalidCandidate)
}

// A release id that already names a candidate is a conflict when any fact of
// the new submission differs, and the stored candidate is left as it was.
func TestReceiveCandidate_ConflictingResubmitWrapsErrReleaseIDConflict(t *testing.T) {
	for name, mutate := range map[string]func(*handlers.ReceiveCandidateInput){
		"project":   func(in *handlers.ReceiveCandidateInput) { in.Project = "billing" },
		"image tag": func(in *handlers.ReceiveCandidateInput) { in.ImageTag = "img:2" },
		"image digest": func(in *handlers.ReceiveCandidateInput) {
			in.ImageDigest = "sha256:2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f2e4f"
		},
		"kind":       func(in *handlers.ReceiveCandidateInput) { in.Kind = "python" },
		"bootstrap":  func(in *handlers.ReceiveCandidateInput) { in.Bootstrap = true },
		"repo":       func(in *handlers.ReceiveCandidateInput) { in.Repo = "acme/fork" },
		"commit sha": func(in *handlers.ReceiveCandidateInput) { in.CommitSHA = "cafebabe" },
	} {
		t.Run(name, func(t *testing.T) {
			deps, store := newDeps(time.Unix(100, 0).UTC())
			require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
			in := validRelease()
			mutate(&in)
			err := handlers.ReceiveCandidate(context.Background(), deps, in)
			require.ErrorIs(t, err, handlers.ErrReleaseIDConflict)
			assert.ErrorContains(t, err, `"rA"`)
			r, gerr := store.GetRelease("rA")
			require.NoError(t, gerr)
			assert.Equal(t, "svc-a", r.ChangedProject())
			assert.Equal(t, "sha-a", r.ImageTags()["svc-a"])
		})
	}
}

// An identical resubmit of a candidate that has already left the queue, and
// whose image-tag map activation has filled in, is still a no-op.
func TestReceiveCandidate_IdenticalResubmitOfAnAdvancedCandidateIsANoOp(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, store := newDeps(now)
	r := releasecheck.NewCandidate("rA", "svc-a", release.Image{Tag: "sha-a", Digest: testImageDigest}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, now)
	r.SetAssembledImages(map[string]release.Image{"svc-a": {Tag: "sha-a", Digest: testImageDigest}, "billing": {Tag: "img:9"}})
	require.NoError(t, r.TransitionToParsing(now))
	store.SeedRelease(r)

	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	got, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusParsing, got.Status())
}

// "dbt" spelled out names the same kind as an absent kind, so it is not a
// conflict.
func TestReceiveCandidate_ExplicitDbtKindMatchesAnAbsentKind(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	in := validRelease()
	in.Kind = "dbt"
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
}

// Two first submissions of one id race: this one's Load finds no row, then a
// concurrent submission commits its check before this one's Create. The insert
// is refused, and the submission is judged against the winner's check instead of
// overwriting it.
func TestReceiveCandidate_LosingARaceToADifferentCandidateIsAConflict(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, store := newDeps(now)
	store.RaceRelease(releasecheck.NewCandidate("rA", "svc-a", release.Image{Tag: "img:winner"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, now))

	in := validRelease()
	in.ImageTag = "img:loser"
	err := handlers.ReceiveCandidate(context.Background(), deps, in)

	require.ErrorIs(t, err, handlers.ErrReleaseIDConflict)
	r, gerr := store.GetRelease("rA")
	require.NoError(t, gerr)
	assert.Equal(t, "img:winner", r.ImageTags()["svc-a"])
}

func TestReceiveCandidate_LosingARaceToTheSameCandidateIsANoOp(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, store := newDeps(now)
	winner := releasecheck.NewCandidate("rA", "svc-a", release.Image{Tag: "sha-a", Digest: testImageDigest}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, now)
	store.RaceRelease(winner)

	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Same(t, winner, r)
}

func TestReceiveCandidate_LosingARaceToAFixIsAKindConflict(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	deps, store := newDeps(now)
	store.RaceRelease(releasecheck.NewFix("rA", "svc-a", release.Image{Tag: "sha-a"}, "rel-0", 1, 1, "", release.ManifestKindDbt, now))
	assert.ErrorIs(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()), handlers.ErrCheckKindConflict)
}

func TestReceiveCandidate_RefusesRebaselineWithoutBootstrap(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Rebaseline = true
	err := handlers.ReceiveCandidate(context.Background(), deps, in)
	require.ErrorIs(t, err, handlers.ErrInvalidCandidate)
	assert.Contains(t, err.Error(), "rebaseline is accepted only together with bootstrap")
	_, getErr := store.GetRelease("rA")
	assert.Error(t, getErr, "a refused submission stores nothing")
}

func TestReceiveCandidate_StoresRebaselineWithBootstrap(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	in := validRelease()
	in.Bootstrap = true
	in.Rebaseline = true
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.True(t, r.IsBootstrap())
	assert.True(t, r.IsRebaseline())
}
