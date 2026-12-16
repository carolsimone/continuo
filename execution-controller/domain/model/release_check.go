package model

// ReleaseCheckKey names the release check a leg's row, a schema Job's try or
// a leg's result belongs to: the tenant that asked for it and the release it
// checks. Two tenants may give their releases the same id, so every lookup,
// lock and key of a release check names both, and one tenant's legs never
// meet another's.
type ReleaseCheckKey struct {
	TenantID  string
	ReleaseID string
}

// String is tenant/release, the one form logs, deduplication keys, advisory
// locks and outbox aggregate ids name a release check by: changing it changes
// those keys.
func (k ReleaseCheckKey) String() string { return k.TenantID + "/" + k.ReleaseID }

// ReleaseCheck is the release check of a leg's row (Mode.IsLeg) or of a
// schema Job's try: its tenant and its release.
func (d *Deployment) ReleaseCheck() ReleaseCheckKey {
	if d.Mode().IsWorkerJob() {
		return ReleaseCheckKey{TenantID: d.TenantID(), ReleaseID: d.job.ReleaseID}
	}
	return ReleaseCheckKey{TenantID: d.TenantID(), ReleaseID: d.ReleaseID()}
}
