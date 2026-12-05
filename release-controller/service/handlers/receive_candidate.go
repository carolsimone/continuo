package handlers

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/maintenance"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/uow"
)

// ErrInvalidCandidate marks a submission the caller got wrong (a missing or
// unsupported field), as opposed to an infrastructure failure while storing it.
// Callers answer it as a client error and everything else as a server error.
var ErrInvalidCandidate = errors.New("invalid candidate")

// refusal is an error whose message is the whole text a caller reads, and that
// matches the sentinel it is answered as.
type refusal struct {
	text string
	as   error
}

func (r refusal) Error() string        { return r.text }
func (r refusal) Is(target error) bool { return target == r.as }

// ErrOntologyDisabled marks a release of kind ontology submitted while the
// install's ontology switch is off. It is an ErrInvalidCandidate, so callers
// answer it as a client error.
var ErrOntologyDisabled error = refusal{
	text: fmt.Sprintf("kind %q is accepted only when the install's ontology switch is on (contracts.ontology.enabled)",
		release.ManifestKindOntology),
	as: ErrInvalidCandidate,
}

// ErrOntologyProjectConflict marks a release that breaks the rules of the
// ontology project: a second ontology project, or a project that changes
// between the kind ontology and a node kind. Callers answer it as a conflict.
var ErrOntologyProjectConflict = errors.New("ontology project conflict")

// ErrReleaseIDConflict marks a submission whose release id already names a
// candidate with a different project, image tag or digest, manifest kind,
// bootstrap flag, rebaseline flag or source change. Callers answer it as a conflict, as they do
// ErrCheckKindConflict.
var ErrReleaseIDConflict = errors.New("release id already names a different candidate")

// ReceiveCandidateInput carries the fields required to register a new release
// candidate. Project, ReleaseID, ImageTag, Repo, and CommitSHA are mandatory,
// and so is ImageDigest for a project that runs its image;
// Bootstrap is optional (defaults false) and, when true, promotes the release
// without validation. Rebaseline is optional (defaults false), is accepted only
// together with Bootstrap, and marks the release as one that re-baselines
// fingerprints. Repo (GitHub owner/name) and CommitSHA (full SHA) identify
// the source change so a downstream agent can locate it; they are opaque to
// release-controller. The manifest-key assembly and image-tag collection for
// other projects happen later in AdvanceQueue, not here, so that we always read
// the production pointers at the moment this release becomes active.
type ReceiveCandidateInput struct {
	Project   string
	ReleaseID string
	ImageTag  string
	// ImageDigest is the digest (sha256:<64 hex>) of the image ImageTag names,
	// and every Job of the release runs the project's image by it. It is
	// required for the kinds dbt and python, whose nodes run in Jobs, and
	// optional for an ontology, which runs none; a missing or malformed one
	// is refused (HTTP 400).
	ImageDigest string
	Bootstrap   bool
	// Rebaseline asks a bootstrap release to tell run-controller to record
	// every live seed as loaded at its new hash instead of reloading it.
	Rebaseline bool
	Repo       string
	CommitSHA  string
	// Kind selects how this project's artifact is parsed: "dbt"
	// (manifest.json — the default when absent, so existing CI callers are
	// untouched), "python" (odcs-bundle.json, uploaded by the domain
	// repo's CI before this POST) or "ontology" (ontology.yaml, the install's
	// company ontology, accepted only while the install's ontology switch is
	// on). Anything else is rejected (HTTP 400).
	Kind string
	// Shadow, SourceOverlayURI, and VerifiesReleaseID are concepts of a fix's
	// release check and are refused here (HTTP 400): a fix's release check is
	// submitted to POST /release-checks instead. The three fields stay on
	// this struct so a stale caller still posting them is answered with a
	// clear error rather than having the values silently ignored.
	Shadow            bool
	SourceOverlayURI  string
	VerifiesReleaseID string
}

func (i ReceiveCandidateInput) validate() error {
	if i.ReleaseID == "" {
		return errors.New("release_id is required")
	}
	if i.Project == "" {
		return errors.New("project is required")
	}
	if i.ImageTag == "" {
		return errors.New("image_tag is required")
	}
	if err := model.ValidateImageDigest(i.ImageDigest); err != nil {
		return err
	}
	if i.Rebaseline && !i.Bootstrap {
		return errors.New("rebaseline is accepted only together with bootstrap")
	}
	if i.Repo == "" {
		return errors.New("repo is required")
	}
	if i.CommitSHA == "" {
		return errors.New("commit_sha is required")
	}
	kind, err := i.manifestKind()
	if err != nil {
		return err
	}
	if i.Shadow || i.SourceOverlayURI != "" || i.VerifiesReleaseID != "" {
		return errors.New("shadow, source_overlay_uri and verifies_release_id are not accepted here; a fix's release check is posted to POST /release-checks")
	}
	if err := i.image().RequireDigest(i.Project, kind); err != nil {
		return fmt.Errorf("%w: send image_digest, the digest (sha256:<64 hex>) your registry reported for the image image_tag names", err)
	}
	return nil
}

// image is the changed project's image the submission names.
func (i ReceiveCandidateInput) image() release.Image {
	return release.Image{Tag: i.ImageTag, Digest: i.ImageDigest}
}

// manifestKind normalizes the optional wire kind: absent/empty means dbt.
func (i ReceiveCandidateInput) manifestKind() (release.ManifestKind, error) {
	if i.Kind == "" {
		return release.ManifestKindDbt, nil
	}
	return release.ParseManifestKind(i.Kind)
}

// resubmitOutcome decides a submission whose release id already names a check:
// nil when it is the same candidate, ErrCheckKindConflict when the id names a
// fix's release check, ErrReleaseIDConflict when it names a different candidate.
func resubmitOutcome(existing *releasecheck.Check, in ReceiveCandidateInput, kind release.ManifestKind) error {
	if existing.Kind() != releasecheck.KindCandidate {
		return fmt.Errorf("%w: %s is a %s", ErrCheckKindConflict, in.ReleaseID, existing.Kind())
	}
	submitted := releasecheck.CandidateSubmission{
		Project: in.Project, Image: in.image(), Kind: kind,
		Bootstrap: in.Bootstrap, Rebaseline: in.Rebaseline, Repo: in.Repo, CommitSHA: in.CommitSHA,
	}
	if !existing.MatchesSubmission(submitted) {
		return fmt.Errorf("%w: %q has a different project, image tag or digest, kind, bootstrap or rebaseline flag, or source change",
			ErrReleaseIDConflict, in.ReleaseID)
	}
	return nil
}

// ReceiveCandidate persists a new Release row in StatusReceived, idempotent on
// the release_id PK: submitting a release id again with the same facts is a
// no-op, whatever status the stored candidate has reached. A bad submission
// returns an error wrapping ErrInvalidCandidate; a check-id kind clash wraps
// ErrCheckKindConflict; a release id that names a candidate with different facts
// wraps ErrReleaseIDConflict; any other error is a storage failure. The caller
// (HTTP handler) is responsible for returning 202 Accepted to CI. It refuses
// with maintenance.ErrActive while maintenance mode is on.
//
// A release of kind ontology is refused with ErrOntologyDisabled while the
// install's ontology switch is off. When the submission would create a check,
// the ontology project's rules apply (ErrOntologyProjectConflict): an install
// has one ontology project, and a project never changes between the kind
// ontology and a node kind. A release id the install already stored is
// answered as a resubmit whatever the install holds now.
func ReceiveCandidate(ctx context.Context, d *Deps, in ReceiveCandidateInput) error {
	if d.Maintenance {
		return maintenance.ErrActive
	}
	if err := in.validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidCandidate, err)
	}
	kind, err := in.manifestKind()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidCandidate, err)
	}
	if kind == release.ManifestKindOntology && !d.OntologyEnabled {
		return ErrOntologyDisabled
	}
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	if kind == release.ManifestKindOntology {
		// The release-queue lock serializes ontology submissions with each
		// other and with promotions, so two submissions for two projects
		// cannot both pass the one-ontology-project check, and a promotion
		// cannot change a production pointer between the check and the insert.
		// It is taken before the check row is loaded, as every holder of both locks
		// takes them.
		if err := u.LockReleaseQueue(ctx); err != nil {
			return fmt.Errorf("lock release queue: %w", err)
		}
	}

	existing, err := u.ReleaseCheckRepo().Load(ctx, in.ReleaseID)
	if err != nil {
		return fmt.Errorf("load check: %w", err)
	}
	if existing == nil {
		if err := refuseOntologyConflict(ctx, u, in.Project, kind); err != nil {
			return err
		}
		r := releasecheck.NewCandidate(in.ReleaseID, in.Project, in.image(), in.Bootstrap, in.Rebaseline, in.Repo, in.CommitSHA, kind, d.Clock.Now())
		inserted, err := u.ReleaseCheckRepo().Create(ctx, r)
		if err != nil {
			return fmt.Errorf("create release: %w", err)
		}
		if inserted {
			if err := u.Commit(); err != nil {
				return fmt.Errorf("commit: %w", err)
			}
			d.Telemetry.ReleaseReceived(ctx, in.ReleaseID)
			return nil
		}
		// A concurrent submission of this id committed its check after the Load
		// above found none, so this submission is a resubmit of that check.
		if existing, err = u.ReleaseCheckRepo().Load(ctx, in.ReleaseID); err != nil {
			return fmt.Errorf("load check: %w", err)
		}
		if existing == nil {
			return fmt.Errorf("release %s was neither inserted nor found", in.ReleaseID)
		}
	}
	if err := resubmitOutcome(existing, in, kind); err != nil {
		return err
	}
	return u.Commit()
}

// kindChangeRefusalText is the refusal for a release of a project whose
// production pointer holds the kind stored, when the release's kind is on the
// other side of the line between the ontology and the node kinds. Intake
// answers it as a conflict and activation ends the check with it as its detail.
func kindChangeRefusalText(project string, stored release.ManifestKind) string {
	return fmt.Sprintf("project %q is released as kind %q: a project cannot change between kind %q and a node kind",
		project, stored, release.ManifestKindOntology)
}

// refuseOntologyConflict returns ErrOntologyProjectConflict when a new release
// of kind for project breaks the rules of the ontology project: the project is
// released with a kind on the other side of the line between the ontology and
// the node kinds, or another project already is the install's ontology, by its
// production pointer or in a candidate check that has not ended.
func refuseOntologyConflict(ctx context.Context, u uow.UnitOfWork, project string, kind release.ManifestKind) error {
	stored, err := u.ProductionPointerRepo().Get(ctx, project)
	if err != nil {
		return fmt.Errorf("get production pointer of %q: %w", project, err)
	}
	isOntology := kind == release.ManifestKindOntology
	if stored != nil && (stored.ManifestKind() == release.ManifestKindOntology) != isOntology {
		return refusal{
			text: kindChangeRefusalText(project, stored.ManifestKind()),
			as:   ErrOntologyProjectConflict,
		}
	}
	if !isOntology {
		return nil
	}
	released, err := u.ProductionPointerRepo().ProjectsWithKind(ctx, release.ManifestKindOntology)
	if err != nil {
		return fmt.Errorf("list the projects released as kind %q: %w", release.ManifestKindOntology, err)
	}
	queued, err := u.ReleaseCheckRepo().ActiveCandidateProjectsWithKind(ctx, release.ManifestKindOntology)
	if err != nil {
		return fmt.Errorf("list the candidate checks of kind %q: %w", release.ManifestKindOntology, err)
	}
	others := slices.DeleteFunc(slices.Concat(released, queued), func(name string) bool { return name == project })
	if len(others) == 0 {
		return nil
	}
	return refusal{
		text: fmt.Sprintf("project %q is the install's ontology: an install has one ontology project", slices.Min(others)),
		as:   ErrOntologyProjectConflict,
	}
}
