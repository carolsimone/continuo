package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// workerLease is the default tenant's worker's row in execution-controller's
// worker_connections, its lease.
type workerLease struct {
	HeldBy            sql.NullString `db:"held_by_instance"`
	Epoch             int64          `db:"epoch"`
	ValidUntilFuture  bool           `db:"valid_until_future"`
	ValidUntilNull    bool           `db:"valid_until_null"`
	DisconnectedSince sql.NullTime   `db:"disconnected_since"`
	// ClockOffsetKnown is true once the connection stored the worker's clock
	// offset, from its Hello or from its first check results.
	ClockOffsetKnown bool `db:"clock_offset_known"`
	// DoneUpTo is the worker's "done up to" execution-controller saved.
	DoneUpTo int64 `db:"done_up_to"`
}

func (l workerLease) String() string {
	return fmt.Sprintf("held_by=%q epoch=%d valid_until_future=%t valid_until_null=%t disconnected_since_set=%t clock_offset_known=%t done_up_to=%d",
		l.HeldBy.String, l.Epoch, l.ValidUntilFuture, l.ValidUntilNull, l.DisconnectedSince.Valid, l.ClockOffsetKnown, l.DoneUpTo)
}

func readWorkerLease(ctx context.Context, clients *testClients) (workerLease, error) {
	var l workerLease
	err := clients.executionDB.GetContext(ctx, &l, `
		SELECT held_by_instance, epoch, coalesce(valid_until > now(), false) AS valid_until_future,
		       valid_until IS NULL AS valid_until_null, disconnected_since,
		       clock_offset_seconds IS NOT NULL AS clock_offset_known, done_up_to
		  FROM worker_connections WHERE tenant_id = 'default' AND worker_id = 'worker'`)
	if errors.Is(err, sql.ErrNoRows) {
		return workerLease{}, nil
	}
	return l, err
}

// kubectlOut runs kubectl in the default namespace and returns its output.
func kubectlOut(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "kubectl", append(args, "-n", "default")...).CombinedOutput() //nolint:gosec // the tests pass fixed arguments
	return strings.TrimSpace(string(out)), err
}

// executionControllerPods names the execution-controller pods, which name the
// instances that may hold a worker's lease.
func executionControllerPods(t *testing.T, ctx context.Context) []string {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "pods", "-l", "app=execution-controller", "-o", "jsonpath={.items[*].metadata.name}")
	require.NoError(t, err, out)
	return strings.Fields(out)
}

// workerCertificate is the certificate the worker keeps in its identity
// Secret.
func workerCertificate(t *testing.T, ctx context.Context) string {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "secret", "worker-identity", "-o", `jsonpath={.data.tls\.crt}`)
	require.NoError(t, err, out)
	return out
}

// waitForWorkerConnected waits until the worker's lease is held by an
// execution-controller instance, valid, at an epoch above after, and returns
// it.
func waitForWorkerConnected(t *testing.T, ctx context.Context, clients *testClients, after int64, timeout time.Duration) workerLease {
	t.Helper()
	var last workerLease
	pollUntilDescribed(t, ctx, timeout, time.Second, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		if err != nil {
			return false, err
		}
		last = l
		return l.HeldBy.Valid && l.ValidUntilFuture && l.Epoch > after, nil
	}, func() string { return "the worker never held its lease: " + last.String() })
	return last
}

// TestE2E_Worker_RegistersConnectsAndKeepsItsIdentity proves the worker
// connection on a fresh install, with no Jobs:
//
//	the worker registers with the standing token and connects → its row in
//	worker_connections shows the execution-controller instance holding it, the
//	epoch and a valid_until in the future
//	→ its pod is deleted → the new pod connects with the identity the old pod
//	  kept in worker-identity, without registering again, at a higher epoch
//	→ the worker is scaled to zero → the closed connection clears the lease
//	  (no holder, no valid_until, disconnected_since set)
//	→ scaled back to one → it connects again.
func TestE2E_Worker_RegistersConnectsAndKeepsItsIdentity(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	// Each step waits at most 3 minutes: a pod start and a connection take
	// seconds, a lease cleared after a pod stops at most one lease duration.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyK8sAvailable(t, ctx)
	t.Cleanup(func() {
		if out, err := kubectlOut(context.Background(), "scale", "deployment/worker", "--replicas=1"); err != nil {
			t.Logf("scale the worker back to one replica: %v: %s", err, out)
		}
	})

	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	require.Contains(t, executionControllerPods(t, ctx), connected.HeldBy.String,
		"the lease names the execution-controller instance that holds the worker's connection")
	cert := workerCertificate(t, ctx)
	require.NotEmpty(t, cert, "the worker keeps its certificate in worker-identity")

	out, err := kubectlOut(ctx, "delete", "pod", "-l", "app=worker", "--wait=true")
	require.NoError(t, err, out)
	reconnected := waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	require.Equal(t, cert, workerCertificate(t, ctx),
		"a restarted worker pod connects with the certificate the earlier pod kept, without registering again")
	t.Logf("the restarted worker holds epoch %d (was %d)", reconnected.Epoch, connected.Epoch)

	out, err = kubectlOut(ctx, "scale", "deployment/worker", "--replicas=0")
	require.NoError(t, err, out)
	var last workerLease
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && !l.HeldBy.Valid && l.ValidUntilNull && l.DisconnectedSince.Valid, err
	}, func() string { return "the closed connection never cleared the lease: " + last.String() })

	out, err = kubectlOut(ctx, "scale", "deployment/worker", "--replicas=1")
	require.NoError(t, err, out)
	waitForWorkerConnected(t, ctx, clients, reconnected.Epoch, 3*time.Minute)
}

// TestE2E_Worker_ARemovedWorkerIsCutOffUntilLetBackIn proves removing a
// worker on the running stack:
//
//	the worker is connected → a row in worker_removals names it → the
//	notification makes the execution-controller instance that holds its
//	connection close it within seconds, and the worker's reconnects are
//	refused, so its lease stays unheld
//	→ the row is deleted → the worker connects again at a higher epoch.
func TestE2E_Worker_ARemovedWorkerIsCutOffUntilLetBackIn(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyK8sAvailable(t, ctx)
	letBackIn := func(ctx context.Context) error {
		_, err := clients.executionDB.ExecContext(ctx, `DELETE FROM worker_removals WHERE tenant_id = 'default' AND worker_id = 'worker'`)
		return err
	}
	t.Cleanup(func() {
		if err := letBackIn(context.Background()); err != nil {
			t.Logf("let the worker back in: %v", err)
		}
	})

	waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	_, err := clients.executionDB.ExecContext(ctx, `INSERT INTO worker_removals (tenant_id, worker_id) VALUES ('default', 'worker')`)
	require.NoError(t, err)

	// The notification closes the connection within seconds; the renewal
	// every 15 seconds would take longer than the 10 seconds allowed here.
	var last workerLease
	pollUntilDescribed(t, ctx, 10*time.Second, 200*time.Millisecond, func() (bool, error) {
		l, err := readWorkerLease(ctx, clients)
		last = l
		return err == nil && !l.HeldBy.Valid, err
	}, func() string { return "the removed worker's connection stayed open: " + last.String() })
	// The worker connects again within about a second, and each connection
	// is refused, so the lease stays unheld and its epoch does not move.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		l, err := readWorkerLease(ctx, clients)
		require.NoError(t, err)
		require.False(t, l.HeldBy.Valid, "a removed worker took its lease again: %s", l)
		require.Equal(t, last.Epoch, l.Epoch, "a removed worker's refused connection raised the epoch")
		time.Sleep(time.Second)
	}

	require.NoError(t, letBackIn(ctx))
	waitForWorkerConnected(t, ctx, clients, last.Epoch, 3*time.Minute)
}

// workerMonitoring is what execution-controller records about the default
// tenant's worker for its metrics and the worker page.
type workerMonitoring struct {
	ClockOffsetKnown bool  `db:"clock_offset_known"`
	LeaseAgeSeconds  int64 `db:"lease_age_seconds"`
	WorkerClosed     int64 `db:"worker_closed"`
	Disconnects      int64 `db:"disconnects"`
	OfflineSpells    int64 `db:"offline_spells"`
}

func readWorkerMonitoring(ctx context.Context, clients *testClients) (workerMonitoring, error) {
	var m workerMonitoring
	err := clients.executionDB.GetContext(ctx, &m, `
		SELECT w.clock_offset_seconds IS NOT NULL AS clock_offset_known,
		       coalesce(extract(epoch FROM now() - w.renewed_at)::bigint, -1) AS lease_age_seconds,
		       coalesce((SELECT total FROM worker_disconnects d
		                  WHERE d.tenant_id = w.tenant_id AND d.worker_id = w.worker_id AND d.reason = 'worker_closed'), 0) AS worker_closed,
		       coalesce((SELECT sum(total) FROM worker_disconnects d
		                  WHERE d.tenant_id = w.tenant_id AND d.worker_id = w.worker_id), 0) AS disconnects,
		       coalesce((SELECT sum(spells) FROM worker_offline_spells o
		                  WHERE o.tenant_id = w.tenant_id AND o.worker_id = w.worker_id), 0) AS offline_spells
		  FROM worker_connections w WHERE w.tenant_id = 'default' AND w.worker_id = 'worker'`)
	return m, err
}

// TestE2E_Worker_ItsConnectionIsMonitored proves what execution-controller
// records about the worker's connection, which its metrics and the worker
// page read:
//
//	the worker is connected → it reports its clock offset after
//	execution-controller's first heartbeat, and its lease was renewed within
//	the last heartbeat interval
//	→ the worker is scaled to zero → its closed connection counts one
//	  disconnect, worker_closed
//	→ scaled back to one → it connects again and the offline spell that ended
//	  is recorded.
func TestE2E_Worker_ItsConnectionIsMonitored(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyK8sAvailable(t, ctx)
	t.Cleanup(func() {
		if out, err := kubectlOut(context.Background(), "scale", "deployment/worker", "--replicas=1"); err != nil {
			t.Logf("scale the worker back to one replica: %v: %s", err, out)
		}
	})

	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	var before workerMonitoring
	// execution-controller sends its first heartbeat 15 seconds after Welcome.
	pollUntilDescribed(t, ctx, time.Minute, time.Second, func() (bool, error) {
		m, err := readWorkerMonitoring(ctx, clients)
		before = m
		return err == nil && m.ClockOffsetKnown && m.LeaseAgeSeconds >= 0 && m.LeaseAgeSeconds <= 20, err
	}, func() string { return fmt.Sprintf("the worker's clock offset or lease renewal was never recorded: %+v", before) })

	out, err := kubectlOut(ctx, "scale", "deployment/worker", "--replicas=0")
	require.NoError(t, err, out)
	var closed workerMonitoring
	pollUntilDescribed(t, ctx, 3*time.Minute, time.Second, func() (bool, error) {
		m, err := readWorkerMonitoring(ctx, clients)
		closed = m
		return err == nil && m.Disconnects > before.Disconnects, err
	}, func() string { return fmt.Sprintf("the closed connection counted no disconnect: before %+v, now %+v", before, closed) })
	require.Equal(t, before.WorkerClosed+1, closed.WorkerClosed,
		"a worker scaled to zero closes its connection itself: before %+v, now %+v", before, closed)

	out, err = kubectlOut(ctx, "scale", "deployment/worker", "--replicas=1")
	require.NoError(t, err, out)
	waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	after, err := readWorkerMonitoring(ctx, clients)
	require.NoError(t, err)
	require.Equal(t, closed.OfflineSpells+1, after.OfflineSpells, "the offline spell that ended is recorded")
}
