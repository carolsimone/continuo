package model

import "maps"

// TenantQuota is how much of one execution-controller instance's file and
// live output path a tenant may use at once: how many file streams (a
// worker's Fetch and Deliver calls) it may hold open, and how many bytes a
// second its files and its containers' live output may move. A tenant over
// its quota waits, so only its own worker's streams slow down.
type TenantQuota struct {
	FileStreams          int
	FileBytesPerSecond   int64
	OutputBytesPerSecond int64
}

// TenantQuotas holds each tenant's quota: its own, or the install's default.
type TenantQuotas struct {
	def TenantQuota
	own map[string]TenantQuota
}

// NewTenantQuotas returns the quotas own names, every other tenant's being
// def.
func NewTenantQuotas(def TenantQuota, own map[string]TenantQuota) TenantQuotas {
	return TenantQuotas{def: def, own: maps.Clone(own)}
}

// Of returns tenant's quota.
func (q TenantQuotas) Of(tenant string) TenantQuota {
	if quota, ok := q.own[tenant]; ok {
		return quota
	}
	return q.def
}
