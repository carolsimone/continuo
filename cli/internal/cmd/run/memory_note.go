package run

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// The two reasons of an attempt that was killed for its memory, as the server names them:
// the task gets another attempt with twice the memory after the first, and none after the
// second, whose Job had the most memory a Job of its project can get.
const (
	reasonMemoryKill          = "oom_killed"
	reasonMemoryKillAtMaximum = "oom_killed_at_maximum"
)

// noteEntry is what to say of a task of which an attempt was killed for its memory.
type noteEntry struct {
	TaskID string `json:"task_id"`
	Note   string `json:"note"`
}

// memoryNotes are the notes of the tasks of attempts, which are in the order of their task,
// then of their number.
func memoryNotes(attempts []attemptEntry) []noteEntry {
	var out []noteEntry
	for len(attempts) > 0 {
		task := attempts[0].TaskID
		n := slices.IndexFunc(attempts, func(a attemptEntry) bool { return a.TaskID != task })
		if n < 0 {
			n = len(attempts)
		}
		if note := memoryNote(attempts[:n]); note != "" {
			out = append(out, noteEntry{TaskID: task, Note: note})
		}
		attempts = attempts[n:]
	}
	return out
}

// memoryNote says which of the attempts of one task were killed for their memory, how much
// the task got after that and which setting to change. It is empty when none was killed, and
// until the memory limit of an attempt after the first kill is known, unless no attempt goes
// on. The ui's note says the same (memory-note.ts), and testdata/memory_notes.json holds the
// cases of both.
func memoryNote(attempts []attemptEntry) string {
	var said []string
	var killedAt int64
	moreIsKnown := false
	for _, a := range attempts {
		if len(said) > 0 && a.memoryLimit() > 0 {
			moreIsKnown = true
		}
		if a.FailureReason != reasonMemoryKill && a.FailureReason != reasonMemoryKillAtMaximum {
			continue
		}
		limit := "its memory limit"
		if a.memoryLimit() > 0 {
			limit = memoryLimit(a.memoryLimit())
			killedAt = max(killedAt, a.memoryLimit())
		}
		who := fmt.Sprintf("Try %d was killed", a.Attempt+1)
		if a.FailureReason == reasonMemoryKillAtMaximum {
			if len(attempts) == 1 {
				who = "Killed"
			}
			said = append(said, fmt.Sprintf("%s at %s, the maximum for project %s.", who, limit, a.ProjectName),
				"An admin can raise it (worker.maxJobSize).")
			return strings.Join(said, " ")
		}
		said = append(said, fmt.Sprintf("%s at %s.", who, limit))
	}
	if len(said) == 0 {
		return ""
	}

	if attempts[len(attempts)-1].goesOn() && !moreIsKnown {
		return ""
	}
	enough, known := largestNotKilled(attempts)
	if known {
		said = append(said, enough.memoryOfTry())
	}
	switch setting := wholeUnits(enough.memoryLimit()); {
	case known && setting > killedAt:
		said = append(said, fmt.Sprintf("Set `memory: %s` on this node.", memorySetting(setting)))
	case killedAt > 0:
		said = append(said, fmt.Sprintf("Set `memory` on this node to more than %s.", memoryLimit(killedAt)))
	default:
		return ""
	}
	return strings.Join(said, " ")
}

// largestNotKilled is the attempt that succeeded, or else the one with the most memory of
// those that were not killed for it, the last one when several had as much. An attempt whose
// limit nobody told, or that ended before its main container started, shows nothing about
// memory and does not count.
func largestNotKilled(attempts []attemptEntry) (attemptEntry, bool) {
	var best attemptEntry
	found := false
	for _, a := range attempts {
		if a.FailureReason == reasonMemoryKill || a.memoryLimit() == 0 || (a.StartedAt == "" && !a.goesOn()) {
			continue
		}
		if a.Status == statusSucceeded || a.memoryLimit() >= best.memoryLimit() {
			best, found = a, true
		}
	}
	return best, found
}

// memoryOfTry says how much memory a has, or had and used.
func (a attemptEntry) memoryOfTry() string {
	limit := memoryLimit(a.memoryLimit())
	if a.goesOn() {
		return fmt.Sprintf("Try %d has %s.", a.Attempt+1, limit)
	}
	said := fmt.Sprintf("Try %d ran with %s", a.Attempt+1, limit)
	if peak := a.Telemetry.MemoryPeakBytes; peak != nil {
		said += " and used " + memoryUsed(*peak)
	}
	return said + "."
}

// memoryLimit is the memory limit of the main container of a, 0 when nobody told it.
func (a attemptEntry) memoryLimit() int64 {
	if a.Telemetry == nil || a.Telemetry.MemoryLimitBytes == nil {
		return 0
	}
	return *a.Telemetry.MemoryLimitBytes
}

// memoryUsed renders an amount of memory a container used: 1.3 GiB, or 921.6 MiB below 1 GiB,
// a half rounded up as the ui does.
func memoryUsed(bytes int64) string {
	unit, name := float64(mib), "MiB"
	if bytes >= gib {
		unit, name = gib, "GiB"
	}
	return fmt.Sprintf("%.1f %s", math.Round(float64(bytes)/unit*10)/10, name)
}

// wholeUnits is bytes rounded down to what the memory setting of a node can say, a whole
// number of Mi. It is never above bytes, which may be the most the node's project allows.
func wholeUnits(bytes int64) int64 { return bytes - bytes%mib }

// memorySetting renders a whole number of Mi as the memory setting of a node takes it: 2Gi,
// or 1536Mi.
func memorySetting(bytes int64) string {
	if bytes%gib == 0 {
		return fmt.Sprintf("%dGi", bytes/gib)
	}
	return fmt.Sprintf("%dMi", bytes/mib)
}
