package model_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/stretchr/testify/assert"
)

func TestHeadroom(t *testing.T) {
	cases := []struct {
		name                   string
		limit, inFlight, batch int
		want                   int
	}{
		{"free capacity below batch", 50, 47, 50, 3},
		{"batch caps a large headroom", 50, 0, 20, 20},
		{"at the cap", 50, 50, 50, 0},
		{"cap lowered below what is in flight", 10, 40, 50, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, model.Headroom(c.limit, c.inFlight, c.batch))
		})
	}
}

// A tenant's Job capacity is the smaller of its Job share and the capacity its
// worker offered in Hello; its room is that capacity less the Jobs it holds.
func TestPlanClaim_ATenantsRoomIsItsJobCapacityLessWhatItHolds(t *testing.T) {
	shares := model.NewJobShares(map[string]int{"acme": 3, "globex": 20}, 50)
	cases := []struct {
		name   string
		held   map[string]int
		offers map[string]int
		tenant string
		want   int
	}{
		{"its share, when its worker offers more", nil, map[string]int{"acme": 10}, "acme", 3},
		{"its worker's offer, when it is below the share", nil, map[string]int{"globex": 4}, "globex", 4},
		{"a worker that named no capacity does not limit", nil, nil, "globex", 20},
		{"what it holds is taken off", map[string]int{"globex": 15}, nil, "globex", 5},
		{"never below 0 when it holds more than its capacity", map[string]int{"acme": 7}, nil, "acme", 0},
		{"a tenant with no share of its own gets the install's Job capacity", map[string]int{"initech": 1}, nil, "initech", 49},
		{"a worker's offer limits a tenant with no share of its own", nil, map[string]int{"initech": 6}, "initech", 6},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rooms := model.PlanClaim(shares, c.held, c.offers)
			got, ok := roomOf(rooms, c.tenant)
			assert.True(t, ok, "the claim names %s", c.tenant)
			assert.Equal(t, c.want, got.Room)
			assert.Equal(t, c.held[c.tenant], got.Held)
		})
	}
}

// A tenant that holds no Job, has no share of its own and whose worker named
// no capacity is not named: it gets the install's Job capacity as its room.
func TestPlanClaim_ATenantNamedNowhereGetsTheInstallsJobCapacity(t *testing.T) {
	rooms := model.PlanClaim(model.NewJobShares(map[string]int{"acme": 3}, 50), map[string]int{"globex": 2}, nil)

	_, named := roomOf(rooms, "initech")
	assert.False(t, named)
	assert.Equal(t, 50, rooms.Others)
	assert.Equal(t, 2, rooms.Held(), "the Jobs every tenant holds")
	assert.Equal(t, []string{"acme", "globex"}, tenantsOf(rooms), "tenants in a stable order")
}

func roomOf(rooms model.ClaimRooms, tenant string) (model.TenantRoom, bool) {
	for _, r := range rooms.Tenants {
		if r.Tenant == tenant {
			return r, true
		}
	}
	return model.TenantRoom{}, false
}

func tenantsOf(rooms model.ClaimRooms) []string {
	var names []string
	for _, r := range rooms.Tenants {
		names = append(names, r.Tenant)
	}
	return names
}
