package handlers

import (
	"context"
	"fmt"
	"strings"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
)

// SeedProductionPointers derives one production pointer per distinct project
// in the production topology topo of release releaseID and upserts it. The
// manifest S3 key for each project is taken verbatim from existingKeys
// (project_name -> s3 key); a project present in topo but absent from
// existingKeys is an error (we cannot point at a manifest we do not know).
// The image (tag and digest) is that of the first of the project's nodes with
// a tag. manifest_kind is derived from the project's own nodes: any
// node whose NodeType.IsPython() is true (python-node, python-csv or python-api)
// makes the project a python project, otherwise ManifestKindDbt; a project whose
// nodes mix python and non-python types is an error (a project is either a
// dbt project or a python project, never both). A python project is
// ManifestKindPython, and its manifest key must name an odcs-bundle.json:
// a python project whose key names anything else is an error. Idempotent:
// re-running upserts the same rows.
// Returns the count of projects seeded.
func SeedProductionPointers(
	ctx context.Context,
	releaseID string,
	topo release.Topology,
	existingKeys map[string]string,
	repo repository.ProductionPointerRepository,
	now time.Time,
) (int, error) {
	// Group nodes by project name; track the image of the first node with a
	// tag (its tag and digest) and which node kinds (dbt vs python) were seen,
	// per project.
	type projectEntry struct {
		image     release.Image
		hasDbt    bool
		hasPython bool
	}
	entries := map[string]*projectEntry{}
	orderSeen := []string{} // deterministic iteration order

	for _, node := range topo {
		if node.ProjectName == "" {
			continue
		}
		if _, exists := entries[node.ProjectName]; !exists {
			entries[node.ProjectName] = &projectEntry{}
			orderSeen = append(orderSeen, node.ProjectName)
		}
		e := entries[node.ProjectName]
		if e.image.Tag == "" && node.ImageTag != "" {
			e.image = release.Image{Tag: node.ImageTag, Digest: node.ImageDigest}
		}
		if pkg_model.NodeType(node.NodeType).IsPython() {
			e.hasPython = true
		} else {
			e.hasDbt = true
		}
	}

	// Validate every project has a manifest key, an unambiguous kind and, for a
	// python project, an odcs-bundle.json key BEFORE writing anything, so any
	// failure aborts the whole seed atomically rather than leaving a partial
	// set of pointers behind.
	for _, project := range orderSeen {
		if _, ok := existingKeys[project]; !ok {
			return 0, fmt.Errorf("no manifest S3 key provided for project %q", project)
		}
		if entries[project].hasDbt && entries[project].hasPython {
			return 0, fmt.Errorf("project %q has both dbt and python nodes; a project must be a single kind", project)
		}
		if entries[project].hasPython && !strings.HasSuffix(existingKeys[project], "/"+odcsBundleName) {
			return 0, fmt.Errorf("python project %q has manifest key %q, which is not an %s; release it as kind python (one ODCS contract per node) and seed from that release",
				project, existingKeys[project], odcsBundleName)
		}
	}

	for _, project := range orderSeen {
		kind := release.ManifestKindDbt
		if entries[project].hasPython {
			kind = release.ManifestKindPython
		}
		pointer := release.NewProductionPointer(project, releaseID, existingKeys[project], entries[project].image, kind, now)
		if err := repo.Upsert(ctx, pointer); err != nil {
			return 0, fmt.Errorf("upsert the production pointer of %q: %w", project, err)
		}
	}

	return len(orderSeen), nil
}
