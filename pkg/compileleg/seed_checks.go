package compileleg

// The seed check files of a release check. The compile Job writes one per seed
// of the project it compiles (the seed's CSV text, its delimiter and its
// declared column types), which the worker stages out into one folder per
// project of the release; a changed seed's check Job stages its own file in.
// The files hold a seed's rows, so they live only while the check runs: the
// release check's teardown deletes the release's whole prefix.
// execution-controller writes, stages and deletes them and release-controller
// names each seed's file on the validation request, so both take the layout
// from here.

const seedChecksRoot = "seed-checks"

// SeedChecksPrefix is the object-storage key prefix that holds every seed check
// file of release releaseID, seed-checks/<release>/.
func SeedChecksPrefix(releaseID string) string {
	return seedChecksRoot + "/" + releaseID + "/"
}

// SeedChecksFolder is the folder that holds the seed check files of project's
// seeds in release releaseID, s3://<bucket>/seed-checks/<release>/<project>/.
func SeedChecksFolder(bucket, releaseID, project string) string {
	return "s3://" + bucket + "/" + SeedChecksPrefix(releaseID) + project + "/"
}

// SeedCheckURI is the seed check file of the seed whose id in its project's
// manifest is manifestUniqueID, in release releaseID.
func SeedCheckURI(bucket, releaseID, project, manifestUniqueID string) string {
	return SeedChecksFolder(bucket, releaseID, project) + SeedCheckFileName(manifestUniqueID)
}

// SeedCheckFileName is the name of a seed's check file in its project's
// folder, and of its member in the compile Job's seed check archive: the
// seed's id in its project's manifest, with .json.
func SeedCheckFileName(manifestUniqueID string) string {
	return manifestUniqueID + ".json"
}
