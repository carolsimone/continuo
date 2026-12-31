package seeds

import (
	"time"

	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// OutageState is how a view stands after a seed's load, or the run of a Python
// node that replaces its table, created the table it reads again, until a task
// of the view succeeds.
type OutageState string

const (
	// OutageMissing: the view was dropped with the old table, so it does not
	// exist until its rebuild succeeds.
	OutageMissing OutageState = "missing"
	// OutageStale: the view still exists but was defined over the old table, so
	// it may answer wrongly until its rebuild succeeds.
	OutageStale OutageState = "stale"
)

// OutageStates are the outage states, in the order they are reported.
func OutageStates() []OutageState { return []OutageState{OutageMissing, OutageStale} }

// OutageStateFor is the state a task that creates its table again leaves the
// views the run rebuilds after it in: a schema_bound engine drops them with the
// table, so they are missing; a late_binding engine leaves them in place,
// stale.
func OutageStateFor(f warehouse.Family) OutageState {
	if f == warehouse.LateBinding {
		return OutageStale
	}
	return OutageMissing
}

// ViewOutage is a view left missing or stale by a task that created the table
// it reads again: since when, the run of that task, and its node in SeedKey, a
// seed or a Python node that replaces its table.
type ViewOutage struct {
	Key     topology.NodeKey
	State   OutageState
	Since   time.Time
	SeedKey topology.NodeKey
	RunID   uuid.UUID
}
