package db_test

import (
	"testing"

	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
)

// execution-controller renews its workers' leases every heartbeat interval, one
// renewal after the other. A renewal that fails on a dead connection must end
// before the next one is due, or the leases come closer to running out with
// each one.
func TestADeadConnectionIsNoticedBeforeTheNextLeaseRenewal(t *testing.T) {
	assert.Less(t, pkgdb.DeadConnectionLimit, workerprotocol.HeartbeatInterval)
}
