package e2e

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// jobContainer is what one container of a Job's pod receives from Secrets and
// as plain values, as the worker built the Job from the recipe's secret roles
// (WORKER_SECRET_ROLES, warehouse-logins.sh), and how much memory it may use.
type jobContainer struct {
	// EnvFrom names the Secrets the container receives whole.
	EnvFrom []string
	// Keys maps an environment name to the "<Secret>/<key>" it is read from.
	Keys map[string]string
	// Values maps an environment name to its plain value.
	Values map[string]string
	// MemoryLimit is the container's memory limit as Kubernetes writes it, such as
	// 2Gi; empty when it has none.
	MemoryLimit string
}

// jobContainersOf reads the containers, init containers included, of every Job
// the label selector names, by container name.
func jobContainersOf(t *testing.T, ctx context.Context, selector string) map[string]jobContainer {
	t.Helper()
	type container struct {
		Name    string `json:"name"`
		EnvFrom []struct {
			SecretRef *struct {
				Name string `json:"name"`
			} `json:"secretRef"`
		} `json:"envFrom"`
		Env []struct {
			Name      string `json:"name"`
			Value     string `json:"value"`
			ValueFrom *struct {
				SecretKeyRef *struct {
					Name string `json:"name"`
					Key  string `json:"key"`
				} `json:"secretKeyRef"`
			} `json:"valueFrom"`
		} `json:"env"`
		Resources struct {
			Limits struct {
				Memory string `json:"memory"`
			} `json:"limits"`
		} `json:"resources"`
	}
	var jobs struct {
		Items []struct {
			Spec struct {
				Template struct {
					Spec struct {
						InitContainers []container `json:"initContainers"`
						Containers     []container `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		} `json:"items"`
	}
	require.NoError(t, kubectlJSON(ctx, &jobs, "get", "jobs", "-n", "default", "-l", selector))
	out := map[string]jobContainer{}
	for _, job := range jobs.Items {
		for _, c := range append(job.Spec.Template.Spec.InitContainers, job.Spec.Template.Spec.Containers...) {
			got := jobContainer{Keys: map[string]string{}, Values: map[string]string{}, MemoryLimit: c.Resources.Limits.Memory}
			for _, from := range c.EnvFrom {
				if from.SecretRef != nil {
					got.EnvFrom = append(got.EnvFrom, from.SecretRef.Name)
				}
			}
			for _, e := range c.Env {
				if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
					got.Keys[e.Name] = e.ValueFrom.SecretKeyRef.Name + "/" + e.ValueFrom.SecretKeyRef.Key
				} else {
					got.Values[e.Name] = e.Value
				}
			}
			out[c.Name] = got
		}
	}
	return out
}

// waitForJobContainers waits until a Job the selector names exists and
// returns its containers.
func waitForJobContainers(t *testing.T, ctx context.Context, selector string, timeout time.Duration) map[string]jobContainer {
	t.Helper()
	var got map[string]jobContainer
	pollUntil(t, ctx, timeout, 2*time.Second, func() (bool, error) {
		got = jobContainersOf(t, ctx, selector)
		return len(got) > 0, nil
	}, "no Job labelled "+selector)
	return got
}

// assertValidationLogins checks, for each node of release check checkID, the
// one Secret its validation Job's dbt-job container receives whole: the
// login that built or copied the node's table.
func assertValidationLogins(t *testing.T, ctx context.Context, checkID string, secretOf map[string]string, timeout time.Duration) {
	t.Helper()
	for nodeID, secret := range secretOf {
		containers := waitForJobContainers(t, ctx, "mode=validation,release-id="+jobLabelValue(checkID)+
			",node-id="+jobLabelValue(nodeID), timeout)
		require.Contains(t, containers, "dbt-job", nodeID)
		assert.Equal(t, []string{secret}, containers["dbt-job"].EnvFrom, "the login of %s's validation Job", nodeID)
	}
}

// notInJobLabel matches the characters a label value cannot hold.
var notInJobLabel = regexp.MustCompile(`[^a-zA-Z0-9._-]`)

// jobLabelValue is s as execution-controller writes it into a Job's label:
// each character a label cannot hold becomes "-", the value is cut to 63
// characters, and the non-alphanumerics at either end are trimmed.
func jobLabelValue(s string) string {
	out := notInJobLabel.ReplaceAllString(s, "-")
	if len(out) > 63 {
		out = out[:63]
	}
	return strings.Trim(out, "-_.")
}
