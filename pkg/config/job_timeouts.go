package config

import "time"

// The job machine timeout's default and the range execution-controller accepts
// (JOB_MACHINE_TIMEOUT_SECONDS, the chart's execution.machineTimeoutMinutes):
// how long a Job may wait, from its creation, until its pod has a machine.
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
