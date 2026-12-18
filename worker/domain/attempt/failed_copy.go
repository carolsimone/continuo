package attempt

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// Failed reports whether the attempt failed, from what the record shows
// alone: its ending is not none, the pod made no container end, or a
// container that ended exited with a code other than 0, or the main
// container never ended. The worker hands continuo the failed-log copy of
// every attempt that failed (Pass). It decides no meaning: an attempt
// that did not fail here may still fail in execution-controller, for a
// result block that reports a failure or dbt finding nothing to do, and its
// log then lies only in the customer's bucket.
func (r Record) Failed() bool {
	if r.Ending != pkgmodel.WorkerEndingNone || len(r.Containers) == 0 {
		return true
	}
	for _, c := range r.Containers {
		if c.Terminated && c.ExitCode != 0 {
			return true
		}
		if !c.Init && !c.Terminated {
			return true
		}
	}
	return false
}
