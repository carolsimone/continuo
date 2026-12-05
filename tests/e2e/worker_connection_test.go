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
}

func (l workerLease) String() string {
	return fmt.Sprintf("held_by=%q epoch=%d valid_until_future=%t valid_until_null=%t disconnected_since_set=%t",
		l.HeldBy.String, l.Epoch, l.ValidUntilFuture, l.ValidUntilNull, l.DisconnectedSince.Valid)
}

func readWorkerLease(ctx context.Context, clients *testClients) (workerLease, error) {
	var l workerLease
	err := clients.executionDB.GetContext(ctx, &l, `
		SELECT held_by_instance, epoch, coalesce(valid_until > now(), false) AS valid_until_future,
		       valid_until IS NULL AS valid_until_null, disconnected_since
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
