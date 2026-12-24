package telemetry

import (
	"slices"
	"time"
)

// TokenAudience is the audience of the pod token: continuo's worker alone, so
// the Kubernetes API refuses the token, and the worker refuses a token made for
// anything else. It is no setting. The chart's admission policy admits a
// projected volume for this audience and no other
// (continuo.objects.workerAdmissionPolicy).
const TokenAudience = "continuo-worker" //nolint:gosec // G101: whom the token is for, no credential

// clockLeeway is how far the clocks of the worker and the API server may differ
// before a token's times count, the minute Kubernetes itself allows.
const clockLeeway = time.Minute

// Claims is what a pod token says. The one who reads it has checked its
// signature.
type Claims struct {
	Issuer             string
	Audiences          []string
	NotBefore, Expires time.Time
	Pod                Pod
}

// Pod is the pod Kubernetes made a token for.
type Pod struct {
	Namespace, Name, UID string
}

// Sender is the attempt whose pod sent a request.
type Sender struct {
	Pod, Job, Attempt string
	// PodCreated is when Kubernetes created the pod.
	PodCreated time.Time
}

// Check returns why a token that says c, signed by the cluster whose tokens
// name issuer, is no valid pod token at now, and nil for one that is.
func (c Claims) Check(issuer string, now time.Time) *Refusal {
	switch {
	case c.Issuer != issuer:
		return Refuse(ReasonOtherIssuer, "the token's issuer is %q, and this cluster's is %q", c.Issuer, issuer)
	case !slices.Contains(c.Audiences, TokenAudience):
		return Refuse(ReasonOtherAudience, "the token is for %q, and a pod token is for %q", c.Audiences, TokenAudience)
	case now.After(c.Expires.Add(clockLeeway)):
		return Refuse(ReasonExpired, "the token was valid until %s", c.Expires.UTC().Format(time.RFC3339))
	case now.Before(c.NotBefore.Add(-clockLeeway)):
		return Refuse(ReasonNotYetValid, "the token is valid from %s, and the worker's clock says %s",
			c.NotBefore.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	}
	return nil
}
