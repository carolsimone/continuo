package attempt

import (
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/rowdump"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// FailedCopy is continuo's copy of a failed attempt's log: the whole log, as
// the container printed it and already masked, with every long run of rows
// cut to its first rows and one line counting the rest (pkg/rowdump), so a
// row dump of customer data does not reach continuo. An error line is never
// cut, and the result block between the markers (pkg/validationresult) stays
// whole, so execution-controller reads it from the copy as the container
// printed it. The customer's bucket keeps the log complete.
func FailedCopy(log string) string {
	begin := strings.Index(log, validationresult.SentinelBegin)
	if begin < 0 {
		return rowdump.Cut(log)
	}
	end := strings.Index(log[begin:], validationresult.SentinelEnd)
	if end < 0 {
		return rowdump.Cut(log)
	}
	end += begin + len(validationresult.SentinelEnd)
	return rowdump.Cut(log[:begin]) + log[begin:end] + rowdump.Cut(log[end:])
}

// Failed reports whether the attempt failed, from what the record shows
// alone: its ending is not none, the pod made no container end, or a
// container that ended exited with a code other than 0, or the main
// container never ended. The worker hands continuo its copy of the log of
// every attempt that failed (FailedCopy). It decides no meaning: an attempt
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
