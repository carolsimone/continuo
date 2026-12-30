package e2e

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// cordonedBySuite is the label of each machine the suite cordoned. machines.sh
// names it too, for the scripts that undo what a killed test run left behind.
const cordonedBySuite = "continuo-e2e/cordoned"

// cordonMachines cordons every machine of the cluster that takes new pods, so
// none does, and returns how many machines there are. The pods that run already
// run on. Each machine it cordons gets the label cordonedBySuite in the same
// write, so one that somebody else cordoned stays cordoned. The machines are
// uncordoned when the test ends; deploy-worker.sh and cleanup-worker.sh uncordon
// them too, in case a killed test run left them cordoned.
func cordonMachines(t *testing.T, ctx context.Context) int {
	t.Helper()
	all, cordoned := readMachines(t, ctx)
	t.Cleanup(func() { uncordonMachines(t) })
	for _, machine := range all {
		if !cordoned[machine] {
			out, err := kubectlOut(ctx, "patch", "node", machine, "--type=merge", "-p",
				`{"metadata":{"labels":{"`+cordonedBySuite+`":"true"}},"spec":{"unschedulable":true}}`)
			require.NoError(t, err, "cordon the machine %s: %s", machine, out)
		}
	}
	t.Logf("the machines take no new pod: %s", strings.Join(all, ", "))
	return len(all)
}

// uncordonMachines lets every machine the suite cordoned take new pods again. A
// machine left cordoned would keep every later test's pods waiting, so a
// failure to uncordon one fails the test.
func uncordonMachines(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	machines, err := kubectlOut(ctx, "get", "nodes", "--selector="+cordonedBySuite, "-o", "name")
	if err != nil {
		t.Errorf("read the machines the suite cordoned: %v: %s", err, machines)
		return
	}
	for _, machine := range strings.Fields(machines) {
		if out, err := kubectlOut(ctx, "patch", machine, "--type=merge", "-p",
			`{"metadata":{"labels":{"`+cordonedBySuite+`":null}},"spec":{"unschedulable":null}}`); err != nil {
			t.Errorf("uncordon %s: %v: %s", machine, err, out)
		}
	}
}

// readMachines returns the names of the cluster's machines, and which of them
// are cordoned.
func readMachines(t *testing.T, ctx context.Context) (all []string, cordoned map[string]bool) {
	t.Helper()
	out, err := kubectlOut(ctx, "get", "nodes", "-o", "json")
	require.NoError(t, err, out)
	var nodes struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Unschedulable bool `json:"unschedulable"`
			} `json:"spec"`
		} `json:"items"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &nodes), "decode the machines")
	cordoned = map[string]bool{}
	for _, n := range nodes.Items {
		all = append(all, n.Metadata.Name)
		cordoned[n.Metadata.Name] = n.Spec.Unschedulable
	}
	return all, cordoned
}

// TestE2E_Machines_ACordonOfSomebodyElseStays proves that the suite undoes only
// its own cordon: a machine somebody cordoned before the tests stays cordoned,
// both when a test ends and when the scripts undo what a killed test run left
// behind. The machine is a Node object with no kubelet behind it.
//
// No new pod of any namespace starts while the machines are cordoned, so this
// test must never run in parallel with another.
func TestE2E_Machines_ACordonOfSomebodyElseStays(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	const byHand = "e2e-cordoned-by-hand"
	t.Cleanup(func() {
		if out, err := kubectlOut(context.Background(), "delete", "node", byHand, "--ignore-not-found"); err != nil {
			t.Errorf("delete the machine %s: %v: %s", byHand, err, out)
		}
	})
	out, err := kubectlApply(ctx, []byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"`+byHand+
		`","labels":{"kubernetes.io/hostname":"`+byHand+`"}},"spec":{"unschedulable":true}}`))
	require.NoError(t, err, out)
	all, before := readMachines(t, ctx)
	require.True(t, before[byHand])
	everyCordoned := map[string]bool{}
	for _, machine := range all {
		everyCordoned[machine] = true
	}

	for name, undo := range map[string]func(){
		"the end of a test": func() { uncordonMachines(t) },
		"the scripts": func() {
			out, err := exec.CommandContext(ctx, "bash", "-c", "source ./machines.sh && uncordon_suite_machines").CombinedOutput()
			require.NoError(t, err, string(out))
		},
	} {
		require.Equal(t, len(all), cordonMachines(t, ctx))
		_, during := readMachines(t, ctx)
		require.Equal(t, everyCordoned, during, "no machine takes a new pod")

		undo()
		_, after := readMachines(t, ctx)
		require.Equal(t, before, after, "%s undoes the suite's cordon and no other", name)
		left, err := kubectlOut(ctx, "get", "nodes", "--selector="+cordonedBySuite, "-o", "name")
		require.NoError(t, err, left)
		require.Empty(t, left, "%s takes the label off", name)
	}
}
