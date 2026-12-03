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
// is false and for the seed build of a fix's release check; the Job
// observation reads its name in the container runtime's message when an image
// has none.
const DbtProgram = "continuo-dbt"

// commandNotStartedReasons are the termination reasons a container runtime
// gives a container whose command it could not start: containerd's and
// Docker's.
var commandNotStartedReasons = map[string]bool{"StartError": true, "ContainerCannotRun": true}

// outdatedBaseImage returns the message of a main container that ran
// continuo-dbt on an image whose dbt base image is too old for it, and ok false
// for any other container. Such an image has no continuo-dbt, so the runtime
// could not start the container and names the program in its message, or has
// an older continuo-dbt, which did not understand its arguments and named
// dbt_base_image_outdated on the termination message.
func outdatedBaseImage(c ContainerObservation) (message string, ok bool) {
	rebuild := "rebuild the image on continuo-dbt-base " + dbtBaseImageVersion + " or later, or copy /usr/local/bin/" +
		DbtProgram + " from that image into it"
	prefix := string(pkgmodel.FailureReasonDbtBaseImageOutdated) + ": "
	switch {
	case commandNotStartedReasons[c.TerminatedReason] && strings.Contains(c.TerminatedMessage, DbtProgram):
		return "the image has no " + DbtProgram + ", the program of continuo's dbt base image that this task runs; " +
			rebuild + " (" + joinReason(c.TerminatedReason, c.TerminatedMessage) + ")", true
	case strings.HasPrefix(c.TerminatedMessage, prefix):
		return "the image's " + DbtProgram + " is older than this task needs (" + strings.TrimPrefix(c.TerminatedMessage, prefix) +
			"); " + rebuild, true
	}
	return "", false
}

// OutdatedBaseImageMessage returns the message of an attempt that failed
// because its team image's dbt base image is too old, which names the version
// to rebuild on, and ok false for any other attempt. No log of the attempt
// says as much, so the message stands over the log's.
func (f AttemptFacts) OutdatedBaseImageMessage() (message string, ok bool) {
	if f.Reason != pkgmodel.FailureReasonDbtBaseImageOutdated {
		return "", false
	}
	return f.Message, true
}
