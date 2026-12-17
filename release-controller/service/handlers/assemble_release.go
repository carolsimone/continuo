package handlers

import (
	"context"
	"log/slog"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/uow"
)

// AssembledSet is the full manifest set for a single-project release, with
// the image (tag and digest) each project's nodes run in.
type AssembledSet struct {
	ManifestKeys []release.ManifestKey
	Images       map[string]release.Image
}

// AssembleManifestSet builds the full manifest set for a single-project release:
// the changed project's new manifest key + every OTHER project's stored pointer.
// existing is the set of production pointers, read once by the caller.
// The changed project's prior pointer (if present) is replaced, never duplicated.
func AssembleManifestSet(existing []*release.ProductionPointer, bucket, changedProject, releaseID string, image release.Image, changedKind release.ManifestKind) AssembledSet {
	keys := []release.ManifestKey{{
		Project: changedProject,
		S3URI:   CanonicalManifestKey(bucket, releaseTenant, changedProject, releaseID, changedKind),
		Kind:    changedKind,
	}}
	images := map[string]release.Image{changedProject: image}
	for _, pointer := range existing {
		if pointer.ProjectName() == changedProject {
			continue // replaced by the fresh delta
		}
		keys = append(keys, release.ManifestKey{Project: pointer.ProjectName(), S3URI: pointer.ManifestS3Key(), Kind: pointer.ManifestKind()})
		images[pointer.ProjectName()] = pointer.Image()
	}
	return AssembledSet{ManifestKeys: keys, Images: images}
}

// applyVerifiedReleaseOverride assembles the rejected release's changed project
// from THAT release's candidate, for a fix's release check whose fix is in a
// different project.
//
// A fix's release check is a single-project delta like any other check: its own
// project carries the fix, and every other project is assembled from its
// production pointer. When the fix edits a DOWNSTREAM project, the
// project whose release was actually rejected is one of those "other"
// projects, so the fix would be checked against that project's PRODUCTION
// code — not the candidate whose rejection the fix is answering. The change
// would then be judged on a graph the failure never occurred in.
//
// The fix's release check therefore names the release it verifies, and that
// release's own changed project is swapped to its candidate manifest key and
// image, tag and digest together, so production's digest never names the
// candidate's image. The original release is read once here; if it is gone, never
// got far enough to have a candidate manifest, the set is left as assembled
// (assembleFor) and the fix's release check runs against production — a
// weaker check, but a running one.
//
// Only the rejected release's own delta is restored. Sibling edits the same
// try made in OTHER projects are not co-verified: one release is one
// project delta, so each fix's release check sees its own change plus the rejected
// candidate. The follow-up release that runs after the fix PR is merged remains
// the gate that judges the whole change together.
func applyVerifiedReleaseOverride(set AssembledSet, bucket string, fix, original *releasecheck.Check) AssembledSet {
	project := original.ChangedProject()
	if project == "" || project == fix.ChangedProject() {
		return set
	}
	key := CanonicalManifestKey(bucket, releaseTenant, project, original.ID(), original.ManifestKind())
	replaced := false
	for i, k := range set.ManifestKeys {
		if k.Project != project {
			continue
		}
		set.ManifestKeys[i] = release.ManifestKey{Project: project, S3URI: key, Kind: original.ManifestKind()}
		replaced = true
	}
	if !replaced {
		// The rejected release's project has no production pointer yet (its
		// first release is the one that was rejected). Its candidate is still
		// what the fix must be judged against, so it joins the set.
		set.ManifestKeys = append(set.ManifestKeys,
			release.ManifestKey{Project: project, S3URI: key, Kind: original.ManifestKind()})
	}
	if image := original.Image(project); image.Tag != "" {
		set.Images[project] = image
	}
	return set
}

// assembleFor builds the manifest set a check runs against: the standard
// single-project assembly, plus — for a fix's release check naming the rejected
// release it verifies — that release's own candidate in place of its
// production pointer. It is called from every site that assembles a set, so a
// fix's compile leg and its parse leg cannot disagree about which
// manifest a project contributes.
func assembleFor(
	ctx context.Context, u uow.UnitOfWork, logger *slog.Logger,
	r *releasecheck.Check, pointers []*release.ProductionPointer, bucket string,
) AssembledSet {
	set := AssembleManifestSet(pointers, bucket, r.ChangedProject(), r.ID(), r.Image(r.ChangedProject()), r.ManifestKind())
	if r.Kind() == releasecheck.KindCandidate || r.VerifiesReleaseID() == "" {
		return set
	}
	original, err := u.ReleaseCheckRepo().Get(ctx, r.VerifiesReleaseID())
	if err != nil || original == nil {
		logger.Warn("a fix's release check verifies a release that cannot be read; assembling from production instead",
			"release_id", r.ID(), "verifies_release_id", r.VerifiesReleaseID(), "error", err)
		return set
	}
	if original.CandidateTopologyRef().IsZero() {
		logger.Warn("the verified release never parsed, so it has no candidate manifest; assembling from production instead",
			"release_id", r.ID(), "verifies_release_id", original.ID())
		return set
	}
	out := applyVerifiedReleaseOverride(set, bucket, r, original)
	logger.Info("a fix's release check assembles the verified release's candidate for its changed project",
		"release_id", r.ID(), "verifies_release_id", original.ID(),
		"project", original.ChangedProject(), "fix_project", r.ChangedProject())
	return out
}
