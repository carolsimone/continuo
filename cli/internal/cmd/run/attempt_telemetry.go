package run

import (
	"fmt"
	"slices"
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

// stageRuntime is the time of a node's runtime as one stage: while the attempt goes
// on, and once it has ended when nobody told how that time splits up. splitRuntime
// are the stages it splits into.
const stageRuntime = "runtime"

var splitRuntime = []string{"runtime_start", "warehouse_time", "runtime_work"}

// momentLayout is RFC3339 with milliseconds, the precision of the stages. Every
// time of an attempt prints in it but the main container's start and end, which
// the kubelet tells in whole seconds.
const momentLayout = "2006-01-02T15:04:05.000Z07:00"

// telemetryEntry is where the time of an attempt went, where its pod ran, what
// its main container used, how much memory that container could use and its queries
// added up. CPUTimeMilliseconds and MemoryPeakBytes are nil when they were not measured,
// and MemoryLimitBytes when the memory limit is not known, so that none reads as 0.
type telemetryEntry struct {
	Stages                 []stageEntry       `json:"stages"`
	WholeMilliseconds      int64              `json:"whole_milliseconds"`
	TaskReadyAt            string             `json:"task_ready_at,omitempty"`
	JobCreatedAt           string             `json:"job_created_at,omitempty"`
	PodHasMachineAt        string             `json:"pod_has_machine_at,omitempty"`
	MainContainerStartedAt string             `json:"main_container_started_at,omitempty"`
	CodeStartedAt          string             `json:"code_started_at,omitempty"`
	RuntimeExitedAt        string             `json:"runtime_exited_at,omitempty"`
	EndRecordedAt          string             `json:"end_recorded_at,omitempty"`
	PodName                string             `json:"pod_name,omitempty"`
	MachineName            string             `json:"machine_name,omitempty"`
	CPUTimeMilliseconds    *int64             `json:"cpu_time_milliseconds,omitempty"`
	MemoryPeakBytes        *int64             `json:"memory_peak_bytes,omitempty"`
	MemoryLimitBytes       *int64             `json:"memory_limit_bytes,omitempty"`
	QueryTotals            []queryTotalsEntry `json:"query_totals,omitempty"`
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
		Stages:                 make([]stageEntry, 0, len(t.GetStages())),
		WholeMilliseconds:      t.GetWholeMilliseconds(),
		TaskReadyAt:            moment(t.GetTaskReadyAt()),
		JobCreatedAt:           moment(t.GetJobCreatedAt()),
		PodHasMachineAt:        moment(t.GetPodHasMachineAt()),
		MainContainerStartedAt: moment(t.GetMainContainerStartedAt()),
		CodeStartedAt:          moment(t.GetCodeStartedAt()),
		RuntimeExitedAt:        moment(t.GetRuntimeExitedAt()),
		EndRecordedAt:          moment(t.GetEndRecordedAt()),
		PodName:                t.GetPodName(),
		MachineName:            t.GetMachineName(),
		CPUTimeMilliseconds:    t.CpuTimeMilliseconds,
		MemoryPeakBytes:        t.MemoryPeakBytes,
		MemoryLimitBytes:       t.MemoryLimitBytes,
		QueryTotals:            toQueryTotals(t.GetQueryTotals()),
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
// the order they happened, what the main container used, its queries added up and
// where the pod ran. goesOn tells that the attempt has not ended: what the main
// container used, and how the time of the runtime splits up, are told with its end.
func (t *telemetryEntry) lines(goesOn bool) []string {
	whole := "whole " + length(t.WholeMilliseconds)
	if goesOn {
		whole += " so far"
	}
	parts := make([]string, 0, len(t.Stages))
	listsRuntime := false
	for _, s := range t.Stages {
		parts = append(parts, s.text(goesOn))
		listsRuntime = listsRuntime || s.Stage == stageRuntime || slices.Contains(splitRuntime, s.Stage)
	}
	out := []string{fmt.Sprintf("%s: %s", whole, strings.Join(parts, ", "))}
	if listsRuntime && !goesOn {
		out = append(out, t.used())
	}
	if len(t.QueryTotals) > 0 {
		out = append(out, allQueries(t.QueryTotals))
	}
	if t.PodName != "" {
		where := "pod " + t.PodName
		if t.MachineName != "" {
			where += " on machine " + t.MachineName
		}
		out = append(out, where)
	}
	return out
}

// text writes s for a person: its name and how long it took. A runtime that is one
// stage reads "no breakdown" once its attempt has ended, as nobody told how its time
// splits up.
func (s stageEntry) text(goesOn bool) string {
	name := strings.ReplaceAll(s.Stage, "_", " ")
	if s.Stage == stageRuntime && !goesOn {
		name += " (no breakdown)"
	}
	switch {
	case s.Milliseconds == nil:
		return name + " unknown"
	case s.State == stageCurrent:
		return name + " " + length(*s.Milliseconds) + " so far"
	default:
		return name + " " + length(*s.Milliseconds)
	}
}

// used writes what the main container of an attempt that ended used, and beside its memory
// peak the memory limit when it is known.
func (t *telemetryEntry) used() string {
	cpu, memory := "not measured", "not measured"
	if t.CPUTimeMilliseconds != nil {
		cpu = length(*t.CPUTimeMilliseconds)
	}
	if t.MemoryPeakBytes != nil {
		memory = fmt.Sprintf("%.1f MiB", float64(*t.MemoryPeakBytes)/mib)
		if t.MemoryLimitBytes != nil {
			memory += " of " + memoryLimit(*t.MemoryLimitBytes)
		}
	}
	return fmt.Sprintf("CPU time %s, memory peak %s", cpu, memory)
}

// The units of memory a person reads, in bytes.
const (
	mib = 1 << 20
	gib = 1 << 30
)

// memoryLimit renders a memory limit in the unit it was most likely written in: 2 GiB,
// 512 MiB, and 953.7 MiB when it is a whole number of neither.
func memoryLimit(bytes int64) string {
	switch {
	case bytes%gib == 0:
		return fmt.Sprintf("%d GiB", bytes/gib)
	case bytes%mib == 0:
		return fmt.Sprintf("%d MiB", bytes/mib)
	default:
		return fmt.Sprintf("%.1f MiB", float64(bytes)/mib)
	}
}

// length renders ms milliseconds as a person reads a duration, such as 1m2.5s.
func length(ms int64) string { return (time.Duration(ms) * time.Millisecond).String() }
