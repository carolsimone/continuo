package config

import "time"

// TaskTimeoutEnvKey names the task timeout: how long the container of a task
// whose node declares no timeout may run, and how long the container of every
// validation, seed-build, compile and table check Job may run. run-controller stamps it on each
// such task's dispatch; execution-controller applies it to the release legs.
const TaskTimeoutEnvKey = "TASK_TIMEOUT_SECONDS"

// The task timeout's default and the range both components accept: the chart's
// runs.taskTimeoutHours, 1 to 168 hours.
const (
	DefaultTaskTimeout = 24 * time.Hour
	MinTaskTimeout     = time.Hour
	MaxTaskTimeout     = 168 * time.Hour
)

// LoadTaskTimeout reads TASK_TIMEOUT_SECONDS, a whole number of seconds from
// MinTaskTimeout to MaxTaskTimeout; unset selects DefaultTaskTimeout. Any other
// value is recorded on v, so the component refuses to start.
func LoadTaskTimeout(v *Validator) time.Duration {
	return wholeSecondsInRange(v, TaskTimeoutEnvKey, DefaultTaskTimeout, MinTaskTimeout, MaxTaskTimeout)
}
