package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestE2E_TenantFiles_TheBaselineIsStoredSealedInTheDefaultTenantsFolder reads
// the raw objects of the baseline the loader wrote in MinIO: service-1's
// manifest and one node's compiled SQL sit in the folder of the default
// tenant's projects, sealed, and none of their plaintext shows; opened with
// the stack's install key, the manifest is dbt's.
func TestE2E_TenantFiles_TheBaselineIsStoredSealedInTheDefaultTenantsFolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)

	manifestKey := projectFileKey("service-1/" + e2eBaselineReleaseID + "/manifest.json")
	requireStoredSealed(t, ctx, clients, manifestKey, `"nodes"`)
	require.Contains(t, string(getS3Object(t, ctx, clients, manifestKey)), `"nodes"`, "the manifest opens with the install key")

	compiled := projectFileKey("service-1/" + e2eBaselineReleaseID + "/compiled/")
	var member string
	for _, key := range listKeys(t, ctx, clients, compiled) {
		if strings.HasSuffix(key, ".sql") {
			member = key
			break
		}
	}
	require.NotEmpty(t, member, "the baseline stores service-1's compiled SQL under %s", compiled)
	requireStoredSealed(t, ctx, clients, member, "select")
	require.Contains(t, strings.ToLower(string(getS3Object(t, ctx, clients, member))), "select", "the compiled SQL opens with the install key")
}
