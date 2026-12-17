package events

import "github.com/carolsimone/continuo/execution-controller/domain/model"

// ReleaseCheck is the release check the request asks for a leg of: the
// tenant its envelope names and its release.
func (e CompileRequested) ReleaseCheck() model.ReleaseCheckKey {
	return model.ReleaseCheckKey{TenantID: e.TenantID, ReleaseID: e.ReleaseID}
}

// ReleaseCheck is the release check the request asks for a leg of: the
// tenant its envelope names and its release.
func (e TableCheckRequested) ReleaseCheck() model.ReleaseCheckKey {
	return model.ReleaseCheckKey{TenantID: e.TenantID, ReleaseID: e.ReleaseID}
}

// ReleaseCheck is the release check the request asks for a leg of: the
// tenant its envelope names and its release.
func (e SeedBuildRequested) ReleaseCheck() model.ReleaseCheckKey {
	return model.ReleaseCheckKey{TenantID: e.TenantID, ReleaseID: e.ReleaseID}
}

// ReleaseCheck is the release check the request asks for a leg of: the
// tenant its envelope names and its release.
func (e ValidationRequested) ReleaseCheck() model.ReleaseCheckKey {
	return model.ReleaseCheckKey{TenantID: e.TenantID, ReleaseID: e.ReleaseID}
}
