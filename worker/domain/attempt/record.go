package attempt

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/rowdump"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// Record is the exit record of one attempt: how it ended, in a word, and what
// each container showed. The worker seals it (Sealed) and writes it on the
// attempt's Job before it sends it, and sends it until execution-controller
// answers that it stored it.
type Record struct {
	Attempt string
	// Intent is the number of the Run intent the record answers.
	Intent uint64
	// DoneUpTo is the worker's "done up to", set on the record of a Run that
	// got no Job, so execution-controller saves it with the record.
	DoneUpTo uint64
	Ending   pkgmodel.WorkerEnding
	// Refusal is why the worker refused the Run, when Ending is refused.
	Refusal pkgmodel.WorkerRefusal
	// PlatformText is what Kubernetes, or the worker, said about the ending.
	PlatformText string
	Containers   []ContainerEnd
	// Output is how many bytes of output the main container wrote.
	Output []OutputTotal
	// LogLocation is where execution-controller stored the attempt's log.
	LogLocation string
	// ResultBlock and LastLines are what Printed returns for the main
	// container's log.
	ResultBlock  string
	LastLines    string
	JobSucceeded bool
	// Digest identifies what the record says; Sealed sets it.
	Digest string
}

// ContainerEnd is what one container of the attempt's pod showed.
type ContainerEnd struct {
	Name       string
	Init       bool
	Terminated bool
	ExitCode   int32
	Reason     string
	Message    string
	StartedAt  *time.Time
	FinishedAt *time.Time
}

// OutputTotal is how many bytes of output a container wrote, and whether all
// of them could be read.
type OutputTotal struct {
	Container string
	Bytes     uint64
	Complete  bool
}

// ContainerEnds returns every container of the pod that decides the
// attempt, init containers first: the pod whose main container terminated,
// else the first pod. It returns none when the Job made no pod.
func (o Observation) ContainerEnds() []ContainerEnd {
	if len(o.Pods) == 0 {
		return nil
	}
	pod := o.Pods[0]
	for _, p := range o.Pods {
		if p.Main.Terminated {
			pod = p
			break
		}
	}
	ends := make([]ContainerEnd, 0, len(pod.Inits)+1)
	for _, c := range pod.Inits {
		ends = append(ends, endOf(c, true))
	}
	return append(ends, endOf(pod.Main, false))
}

func endOf(c Container, init bool) ContainerEnd {
	return ContainerEnd{Name: c.Name, Init: init, Terminated: c.Terminated, ExitCode: c.ExitCode,
		Reason: c.Reason, Message: c.Message, StartedAt: c.StartedAt, FinishedAt: c.FinishedAt}
}

// Printed returns what a container's log carries for the record: the text
// between the result block markers (pkg/validationresult), and the last
// workerprotocol.ExitTailLines lines of the rest, once every long run of rows
// in it was cut to its first rows and a count line (pkg/rowdump). Error lines
// are never cut.
func Printed(log string) (resultBlock, lastLines string) {
	clean, block := validationresult.Split(log)
	cut := strings.Split(strings.TrimRight(rowdump.Cut(clean), "\n"), "\n")
	if len(cut) > workerprotocol.ExitTailLines {
		cut = cut[len(cut)-workerprotocol.ExitTailLines:]
	}
	return block, strings.Join(cut, "\n")
}

// Sealed returns r with its digest: a SHA-256 of everything the record says,
// so a record sent again is recognised and one that changed is not.
func (r Record) Sealed() Record {
	h := sha256.New()
	// A hash never fails a write.
	field := func(v any) { _, _ = fmt.Fprintf(h, "%q\x00", fmt.Sprint(v)) }
	for _, v := range []any{workerprotocol.ExitVersion, r.Attempt, r.Intent, r.DoneUpTo, r.Ending, r.Refusal, r.PlatformText,
		r.LogLocation, r.ResultBlock, r.LastLines, r.JobSucceeded} {
		field(v)
	}
	for _, c := range r.Containers {
		for _, v := range []any{c.Name, c.Init, c.Terminated, c.ExitCode, c.Reason, c.Message} {
			field(v)
		}
		timeField(h, c.StartedAt)
		timeField(h, c.FinishedAt)
	}
	for _, o := range r.Output {
		for _, v := range []any{o.Container, o.Bytes, o.Complete} {
			field(v)
		}
	}
	r.Digest = "sha256:" + hex.EncodeToString(h.Sum(nil))
	return r
}

func timeField(h hash.Hash, t *time.Time) {
	if t == nil {
		_, _ = fmt.Fprint(h, "-\x00")
		return
	}
	_, _ = fmt.Fprintf(h, "%s\x00", t.UTC().Format(time.RFC3339Nano))
}
