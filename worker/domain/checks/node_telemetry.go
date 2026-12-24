package checks

import (
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// Part is what the worker last found of one thing the node telemetry check
// needs: Problem, empty when it is in order, and when. A zero At is a thing the
// worker has not looked at yet.
type Part struct {
	Problem string
	At      time.Time
}

// NodeTelemetry is the result of the node telemetry check
// (model.WorkerCheckNodeTelemetry), given what it needs: it fails while one of
// parts has a problem, naming each, and passes once every part is in order.
func NodeTelemetry(parts ...Part) Result {
	var problems []string
	var last time.Time
	known := true
	for _, p := range parts {
		if p.Problem != "" {
			problems = append(problems, p.Problem)
		}
		if p.At.IsZero() {
			known = false
		} else if p.At.After(last) {
			last = p.At
		}
	}
	switch {
	case len(problems) > 0:
		return Fail(model.WorkerCheckNodeTelemetry, bounded(strings.Join(problems, "; "), maxProblemBytes), last)
	case !known:
		return Fail(model.WorkerCheckNodeTelemetry, NotCheckedYet, time.Time{})
	}
	return Pass(model.WorkerCheckNodeTelemetry, last)
}
