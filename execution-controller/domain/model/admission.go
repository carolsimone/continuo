package model

import (
	"maps"
	"slices"
)

// ScopeGlobal names the capacity record every deployment is admitted under.
const ScopeGlobal = "global"

// Headroom returns how many deployments may be reserved now: the capacity left
// under limit while inFlight are held, at most batch, and never below zero (a
// limit lowered below what is already in flight admits nothing until enough
// deployments finish).
func Headroom(limit, inFlight, batch int) int {
	free := limit - inFlight
	if free > batch {
		free = batch
	}
	if free < 0 {
		return 0
	}
	return free
}

// JobShares holds each tenant's Job share: how many Jobs the tenant may run at
// once by its own setting. A tenant with no share of its own gets the
// install's Job capacity.
type JobShares struct {
	own             map[string]int
	installCapacity int
}

// NewJobShares returns the shares own names, every other tenant's being
// installCapacity, the install's Job capacity.
func NewJobShares(own map[string]int, installCapacity int) JobShares {
	return JobShares{own: maps.Clone(own), installCapacity: installCapacity}
}

// of returns tenant's Job share.
func (s JobShares) of(tenant string) int {
	if share, ok := s.own[tenant]; ok {
		return share
	}
	return s.installCapacity
}

// TenantRoom is one tenant's place in a claim: the Jobs it holds and how many
// more of its due deployments the claim may reserve.
type TenantRoom struct {
	Tenant string
	Held   int
	Room   int
}

// ClaimRooms is how many due deployments of each tenant one claim may reserve.
// Tenants names, in tenant order, every tenant that holds a Job, has a share of
// its own or whose worker named the capacity it offers; any other tenant holds
// nothing and may be given up to Others.
type ClaimRooms struct {
	Tenants []TenantRoom
	Others  int
}

// Held returns the Jobs every tenant holds together.
func (c ClaimRooms) Held() int {
	n := 0
	for _, t := range c.Tenants {
		n += t.Held
	}
	return n
}

// PlanClaim returns each tenant's room: its Job capacity less the Jobs it
// holds (held), never below 0. A tenant's Job capacity is its share, or the
// capacity its worker offered in Hello (offers) when that is smaller; a tenant
// offers leaves out is limited by its share alone.
func PlanClaim(shares JobShares, held, offers map[string]int) ClaimRooms {
	names := map[string]struct{}{}
	for _, m := range []map[string]int{shares.own, held, offers} {
		for tenant := range m {
			names[tenant] = struct{}{}
		}
	}
	rooms := ClaimRooms{Tenants: make([]TenantRoom, 0, len(names)), Others: shares.installCapacity}
	for _, tenant := range slices.Sorted(maps.Keys(names)) {
		capacity := shares.of(tenant)
		if offer, ok := offers[tenant]; ok && offer < capacity {
			capacity = offer
		}
		rooms.Tenants = append(rooms.Tenants, TenantRoom{Tenant: tenant, Held: held[tenant],
			Room: max(capacity-held[tenant], 0)})
	}
	return rooms
}
