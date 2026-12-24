package run

import (
	"fmt"
	"strings"
	"time"

	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The states of a stage as the server names them; a stage in any other state
// has ended.
const (
	stageCurrent = "current"
	stageUnknown = "unknown"
)

// stageRuntime is the stage in which the node's runtime works, one part whose
// inside the server knows nothing of.
const stageRuntime = "runtime"

// momentLayout is RFC3339 with milliseconds, the precision of the stages. Every
// time of an attempt prints in it but the main container's start and end, which
// the kubelet tells in whole seconds.
const momentLayout = "2006-01-02T15:04:05.000Z07:00"

// telemetryEntry is where the time of an attempt went, and where its pod ran.
type telemetryEntry struct {
	Stages            []stageEntry `json:"stages"`
	WholeMilliseconds int64        `json:"whole_milliseconds"`
	TaskReadyAt       string       `json:"task_ready_at,omitempty"`
	JobCreatedAt      string       `json:"job_created_at,omitempty"`
	PodHasMachineAt   string       `json:"pod_has_machine_at,omitempty"`
	EndRecordedAt     string       `json:"end_recorded_at,omitempty"`
	PodName           string       `json:"pod_name,omitempty"`
	MachineName       string       `json:"machine_name,omitempty"`
}

// stageEntry is one stage. Milliseconds is nil when the stage's length is
// unknown, so that it never reads as a stage of no length.
type stageEntry struct {
	Stage        string `json:"stage"`
	State        string `json:"state"`
	Milliseconds *int64 `json:"milliseconds,omitempty"`
}

// toTelemetryEntry converts t; nil when the attempt has none.
func toTelemetryEntry(t *runv1.AttemptTelemetry) *telemetryEntry {
	if t == nil {
		return nil
	}
	out := &telemetryEntry{
		Stages:            make([]stageEntry, 0, len(t.GetStages())),
		WholeMilliseconds: t.GetWholeMilliseconds(),
		TaskReadyAt:       moment(t.GetTaskReadyAt()),
		JobCreatedAt:      moment(t.GetJobCreatedAt()),
		PodHasMachineAt:   moment(t.GetPodHasMachineAt()),
		EndRecordedAt:     moment(t.GetEndRecordedAt()),
		PodName:           t.GetPodName(),
		MachineName:       t.GetMachineName(),
	}
	for _, s := range t.GetStages() {
		entry := stageEntry{Stage: s.GetStage(), State: s.GetState()}
		if entry.State != stageUnknown {
			ms := s.GetMilliseconds()
			entry.Milliseconds = &ms
		}
		out.Stages = append(out.Stages, entry)
	}
	return out
}

// moment renders ts in UTC, or "" when it is unset.
func moment(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return ""
	}
	return ts.AsTime().UTC().Format(momentLayout)
}

// lines writes t for a person: the whole time with the stages it is made of, in
// the order they happened, and where the pod ran.
func (t *telemetryEntry) lines() []string {
	whole := "whole " + length(t.WholeMilliseconds)
	parts := make([]string, 0, len(t.Stages))
	for _, s := range t.Stages {
		part := strings.ReplaceAll(s.Stage, "_", " ")
		if s.Milliseconds == nil {
			parts = append(parts, part+" unknown")
			continue
		}
		part += " " + length(*s.Milliseconds)
		if s.State == stageCurrent {
			part += " so far"
			whole += " so far"
		}
		if s.Stage == stageRuntime {
			part += " (no breakdown)"
		}
		parts = append(parts, part)
	}
	out := []string{fmt.Sprintf("%s: %s", whole, strings.Join(parts, ", "))}
	if t.PodName != "" {
		where := "pod " + t.PodName
		if t.MachineName != "" {
			where += " on machine " + t.MachineName
		}
		out = append(out, where)
	}
	return out
}

// length renders ms milliseconds as a person reads a duration, such as 1m2.5s.
func length(ms int64) string { return (time.Duration(ms) * time.Millisecond).String() }
