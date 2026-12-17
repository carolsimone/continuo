package compileleg

import (
	"fmt"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// The seed check files of a release check. The compile Job writes one per seed
// of the project it compiles (the seed's CSV text, its delimiter and its
// declared column types), which the worker stages out into one folder per
// project of the release, in the tenant's folder (pkg/tenantfiles); a changed
// seed's check Job stages its own file in.
// The files hold a seed's rows, so they live only while the check runs: the
// release check's teardown deletes the release's whole prefix.
// execution-controller writes, stages and deletes them and release-controller
// names each seed's file on the validation request, so both take the layout
// from here.

const seedChecksRoot = "seed-checks"

// SeedChecksPrefix is the object-storage key prefix that holds every seed check
// file of tenant's release releaseID, tenants/<tenant>/seed-checks/<release>/.
func SeedChecksPrefix(tenant, releaseID string) string {
	return tenantfiles.Key(tenant, seedChecksRoot+"/"+releaseID+"/")
}

// SeedChecksFolder is the folder that holds the seed check files of project's
// seeds in tenant's release releaseID,
// s3://<bucket>/tenants/<tenant>/seed-checks/<release>/<project>/.
func SeedChecksFolder(bucket, tenant, releaseID, project string) string {
	return "s3://" + bucket + "/" + SeedChecksPrefix(tenant, releaseID) + project + "/"
}

// SeedCheckURI is the seed check file of the seed whose id in its project's
// manifest is manifestUniqueID, in tenant's release releaseID.
func SeedCheckURI(bucket, tenant, releaseID, project, manifestUniqueID string) string {
	return SeedChecksFolder(bucket, tenant, releaseID, project) + SeedCheckFileName(manifestUniqueID)
}

// SeedCheckFileName is the name of a seed's check file in its project's
// folder, and of its member in the compile Job's seed check archive: the
// seed's id in its project's manifest, with .json.
func SeedCheckFileName(manifestUniqueID string) string {
	return manifestUniqueID + ".json"
}

// SeedCheckFile is the place of one seed check file in storage: the release
// whose compile copied it, the seed's project and the file's name in that
// project's folder (SeedCheckFileName).
type SeedCheckFile struct {
	Tenant    string
	ReleaseID string
	Project   string
	FileName  string
}

// ParseSeedCheckURI reads the place of the seed check file stored at uri,
// s3://<bucket>/tenants/<tenant>/seed-checks/<release>/<project>/<file>
// (SeedCheckURI). A uri
// of another shape, or with an empty part, is an error.
func ParseSeedCheckURI(uri string) (SeedCheckFile, error) {
	key, ok := strings.CutPrefix(uri, "s3://")
	parts := strings.Split(key, "/")
	if !ok || len(parts) != 7 || parts[1]+"/" != tenantfiles.Root || parts[3] != seedChecksRoot || slices.Contains(parts, "") {
		return SeedCheckFile{}, fmt.Errorf("%q is no place of a seed check file, s3://<bucket>/%s<tenant>/%s/<release_id>/<project>/<file>",
			uri, tenantfiles.Root, seedChecksRoot)
	}
	return SeedCheckFile{Tenant: parts[2], ReleaseID: parts[4], Project: parts[5], FileName: parts[6]}, nil
}
