package model

import (
	"strconv"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// AdoptableJobOf is the Job an execution-controller of an earlier version
// created itself for the attempt of mode whose Job is named jobName, before
// every Job ran on the worker, as the worker finds it when it claims the
// attempt: the Job of a task's attempt carries app=dbt-job and the attempt's
// task (task-id) and number (attempt); the Job of a release check leg's node
// carries app=dbt-job and the leg's mode. A schema Job's or a dependents
// drop's try always ran on the worker, so the worker adopts nothing for it.
func AdoptableJobOf(mode Mode, jobName, taskID string, attempt int) workerconn.AdoptableJob {
	switch {
	case mode == ModeProduction:
		return workerconn.AdoptableJob{Name: jobName,
			Labels: map[string]string{"app": "dbt-job", "task-id": taskID, "attempt": strconv.Itoa(attempt)}}
	case mode.IsLeg():
		return workerconn.AdoptableJob{Name: jobName, Labels: map[string]string{"app": "dbt-job", "mode": string(mode)}}
	}
	return workerconn.AdoptableJob{}
}
