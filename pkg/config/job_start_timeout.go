package config

import "time"

// The job start timeout's default and the range execution-controller accepts
// (JOB_START_TIMEOUT_SECONDS, the chart's execution.startTimeoutMinutes): how
// long a Job's pod may take to start a container. A Job's deadline is its
// start timeout plus how long its container may run, so the worker's largest
// deadline cap is MaxJobStartTimeout plus MaxTaskTimeout.
const (
	DefaultJobStartTimeout = 15 * time.Minute
	MinJobStartTimeout     = time.Minute
	MaxJobStartTimeout     = 2 * time.Hour
)
