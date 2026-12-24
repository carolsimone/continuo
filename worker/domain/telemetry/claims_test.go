package telemetry_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// The token of a pod holds in its own cluster, for the worker, from a minute
// before its first moment to a minute after its last.
func TestAClaimHoldsForTheWorkerWithinItsTimes(t *testing.T) {
	const cluster, elsewhere = "https://kubernetes.default.svc", "https://elsewhere.example"
	from := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	until := from.Add(time.Hour)
	for name, c := range map[string]struct {
		issuer    string
		audiences []string
		at        time.Time
		reason    telemetry.Reason
	}{
		"while it is valid":                 {cluster, []string{"continuo-worker"}, from.Add(time.Minute), ""},
		"for others beside the worker":      {cluster, []string{"someone", "continuo-worker"}, from, ""},
		"a minute early":                    {cluster, []string{"continuo-worker"}, from.Add(-time.Minute), ""},
		"more than a minute early":          {cluster, []string{"continuo-worker"}, from.Add(-time.Minute - time.Second), "not_yet_valid"},
		"a minute late":                     {cluster, []string{"continuo-worker"}, until.Add(time.Minute), ""},
		"more than a minute late":           {cluster, []string{"continuo-worker"}, until.Add(time.Minute + time.Second), "expired"},
		"for the Kubernetes API":            {cluster, []string{cluster}, from, "other_audience"},
		"for nobody":                        {cluster, nil, from, "other_audience"},
		"from another cluster":              {elsewhere, []string{"continuo-worker"}, from, "other_issuer"},
		"with no issuer":                    {"", []string{"continuo-worker"}, from, "other_issuer"},
		"from another cluster, and expired": {elsewhere, []string{"continuo-worker"}, until.Add(time.Hour), "other_issuer"},
	} {
		t.Run(name, func(t *testing.T) {
			refusal := telemetry.Claims{Issuer: c.issuer, Audiences: c.audiences, NotBefore: from, Expires: until}.Check(cluster, c.at)
			if c.reason == "" {
				assert.Nil(t, refusal)
				return
			}
			require.NotNil(t, refusal)
			assert.Equal(t, c.reason, refusal.Reason, refusal.Why)
			assert.NotEmpty(t, refusal.Why)
		})
	}
}
