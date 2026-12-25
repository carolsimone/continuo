package ports

import (
	"context"

	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// NodeTelemetry takes the requests of the worker's telemetry port
// (service/telemetrysends).
type NodeTelemetry interface {
	// Take takes one request that shows token, empty when it shows none. It
	// calls read, which reads what the request tells, only once the token has
	// proved a live pod of one of the worker's Jobs. It returns why the request
	// is refused, nil when it was taken.
	Take(ctx context.Context, token string, read func() (telemetry.Request, *telemetry.Refusal)) *telemetry.Refusal
}

// AttemptTelemetry keeps the node telemetry of the attempts the worker follows
// (service/attempts).
type AttemptTelemetry interface {
	// KeepTelemetry keeps what request, which the pod from sent, tells of its
	// attempt. It returns false when no exit record would have it: the worker
	// follows no such attempt, or the attempt's record has its numbers already.
	KeepTelemetry(from telemetry.Sender, request telemetry.Request) bool
}

// TokenKeys reads who signs the tokens of the worker's cluster.
type TokenKeys interface {
	// Read reads the cluster's issuer and the keys it signs with now.
	Read(ctx context.Context) (KeySet, error)
}

// KeySet is the cluster's issuer and keys as they were read once.
type KeySet interface {
	// Issuer is what the cluster's tokens name as their issuer.
	Issuer() string
	// Open returns what token says, once it was signed with one of the keys.
	// It refuses a token signed with a key that is not there with
	// telemetry.ReasonUnknownKey.
	Open(token string) (telemetry.Claims, *telemetry.Refusal)
}

// JobPods knows the pods of the worker's Jobs.
type JobPods interface {
	// LivePod returns the attempt of pod, and false when pod is none of the
	// worker's Jobs', ended or is gone. It asks the API server nothing.
	LivePod(pod telemetry.Pod) (telemetry.Sender, bool)
}

// TelemetryCounts counts the requests of the telemetry port.
type TelemetryCounts interface {
	TelemetryTaken(kind telemetry.Kind)
	TelemetryRefused(reason telemetry.Reason)
}
