package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// JobMachineTimeoutEnvKey names the job machine timeout: how long a Job may
// wait, from its creation, until its pod has a machine. execution-controller
// writes it into the recipe of each Job, and agent-remediation gives a fix's
// release check that long on top of its own timeout.
const JobMachineTimeoutEnvKey = "JOB_MACHINE_TIMEOUT_SECONDS"

// The job machine timeout's default and the range the components accept: the
// chart's execution.machineTimeoutMinutes, 1 to 1440 minutes.
const (
	DefaultJobMachineTimeout = 60 * time.Minute
	MinJobMachineTimeout     = time.Minute
	MaxJobMachineTimeout     = 24 * time.Hour
)

// The job start timeout's default and the range execution-controller accepts
// (JOB_START_TIMEOUT_SECONDS, the chart's execution.startTimeoutMinutes): how
// long a Job's pod may take, from the moment it has its machine, to start a
// container.
const (
	DefaultJobStartTimeout = 15 * time.Minute
	MinJobStartTimeout     = time.Minute
	MaxJobStartTimeout     = 2 * time.Hour
)

// MaxJobLifetime is the longest a Job that execution-controller describes may
// exist: the longest wait for a machine, the longest start and the longest its
// container may run. It is the worker's largest deadline cap.
const MaxJobLifetime = MaxJobMachineTimeout + MaxJobStartTimeout + MaxTaskTimeout

// LoadJobMachineTimeout reads JOB_MACHINE_TIMEOUT_SECONDS, whole seconds from
// MinJobMachineTimeout to MaxJobMachineTimeout; unset selects
// DefaultJobMachineTimeout. Any other value is recorded on v, so the component
// refuses to start.
func LoadJobMachineTimeout(v *Validator) time.Duration {
	return wholeSecondsInRange(v, JobMachineTimeoutEnvKey, DefaultJobMachineTimeout, MinJobMachineTimeout, MaxJobMachineTimeout)
}

// LoadJobStartTimeout reads JOB_START_TIMEOUT_SECONDS, whole seconds from
// MinJobStartTimeout to MaxJobStartTimeout; unset selects
// DefaultJobStartTimeout. Any other value is recorded on v, so the component
// refuses to start.
func LoadJobStartTimeout(v *Validator) time.Duration {
	return wholeSecondsInRange(v, "JOB_START_TIMEOUT_SECONDS", DefaultJobStartTimeout, MinJobStartTimeout, MaxJobStartTimeout)
}

// wholeSecondsInRange reads key as a whole number of seconds from lo to hi;
// unset selects fallback. Any other value is recorded on v, naming the key. The
// seconds are compared with the range before they become a duration, so a value
// too large for one is refused rather than wrapped into the range.
func wholeSecondsInRange(v *Validator, key string, fallback, lo, hi time.Duration) time.Duration {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	minSecs, maxSecs := int(lo.Seconds()), int(hi.Seconds())
	n, err := strconv.Atoi(raw)
	if err != nil || n < minSecs || n > maxSecs {
		v.Add(fmt.Sprintf("%s (invalid value %q: expected whole seconds from %d to %d)", key, raw, minSecs, maxSecs))
		return fallback
	}
	return time.Duration(n) * time.Second
}
