package model

import (
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// dbtBaseImageVersion is the first version of continuo's dbt base image,
// continuo-dbt-base, whose continuo-dbt does every step this
// execution-controller asks of it. pkg/deploycheck holds the dbt image
// contract document to the same version.
const dbtBaseImageVersion = "v0.26.0"

// DbtProgram is continuo-dbt, the program continuo's dbt base image installs
// on the PATH of a team's dbt image. A team container runs it as its one
// command for an operator's full refresh of a seed whose full refresh setting
// is false, and for the compile and the seed build of a fix's release check;
// the Job observation reads its name in the container runtime's message when
// an image has none.
const DbtProgram = "continuo-dbt"

// commandNotStartedReasons are the termination reasons a container runtime
// gives a container whose command it could not start: containerd's and
// Docker's.
var commandNotStartedReasons = map[string]bool{"StartError": true, "ContainerCannotRun": true}

// outdatedBaseImage reports whether a container shows that its image's
// dbt base image is too old for continuo-dbt, with the container's own
// message. Such an image has no continuo-dbt, so the runtime could not start
// the container and names the program in its message, or has an older
// continuo-dbt, which did not understand its arguments and named
// dbt_base_image_outdated on the termination message. Only a container that
// runs continuo-dbt counts (Deployment.Observe).
func outdatedBaseImage(c ContainerObservation) (message string, ok bool) {
	switch {
	case commandNotStartedReasons[c.TerminatedReason] && namesDbtProgram(c.TerminatedMessage):
		return joinReason(c.TerminatedReason, c.TerminatedMessage), true
	case strings.HasPrefix(c.TerminatedMessage, outdatedPrefix):
		return c.TerminatedMessage, true
	}
	return "", false
}

// namesDbtProgram reports whether a container runtime's message names
// continuo-dbt as the executable it could not start: quoted, as runc and CRI-O
// write it (exec: "continuo-dbt": …, executable file `continuo-dbt` …), or as
// the path it found but could not run (exec /usr/local/bin/continuo-dbt: …). A
// pod, Job or path whose name merely contains the word is not it.
func namesDbtProgram(message string) bool {
	return strings.Contains(message, `"`+DbtProgram+`"`) || strings.Contains(message, "`"+DbtProgram+"`") ||
		strings.Contains(message, "/"+DbtProgram+":")
}

// outdatedPrefix starts the termination message an older continuo-dbt writes.
const outdatedPrefix = string(pkgmodel.FailureReasonDbtBaseImageOutdated) + ": "

// OutdatedBaseImageMessage returns the message of an attempt that failed
// because its team image's dbt base image is too old: what was wrong, the
// version to rebuild on and the container's own words. ok is false for any
// other attempt. No log of the attempt names the version, so the message
// stands over the log's.
func (f AttemptFacts) OutdatedBaseImageMessage() (message string, ok bool) {
	if f.Reason != pkgmodel.FailureReasonDbtBaseImageOutdated {
		return "", false
	}
	rebuild := "rebuild the image on continuo-dbt-base " + dbtBaseImageVersion + " or later, or copy /usr/local/bin/" +
		DbtProgram + " from that image into it"
	if detail, older := strings.CutPrefix(f.Message, outdatedPrefix); older {
		return "the image's " + DbtProgram + " is older than this task needs (" + detail + "); " + rebuild, true
	}
	return "the image has no " + DbtProgram + ", the program of continuo's dbt base image that this task runs; " +
		rebuild + " (" + f.Message + ")", true
}
