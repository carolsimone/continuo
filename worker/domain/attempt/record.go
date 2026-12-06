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

// The budgets of a record's free text, counted in the bytes each takes once
// escaped in a quoted string (TextCost), which keep a sealed record far
// below the 256 KiB Kubernetes allows for all of a Job's annotations.
const (
	MaxLastLinesBytes        = 32 << 10
	MaxResultBlockBytes      = 96 << 10
	MaxPlatformTextBytes     = 8 << 10
	MaxContainerMessageBytes = 2 << 10
)

// TextCost is how many bytes s takes escaped in a quoted string: six for a
// control character, two for a quote or a backslash, one for any other byte.
func TextCost(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		n += byteCost(s[i])
	}
	return n
}

func byteCost(b byte) int {
	switch {
	case b < 0x20:
		return 6
	case b == '"' || b == '\\':
		return 2
	}
	return 1
}

// keepStart returns the longest start of s whose TextCost is at most n.
func keepStart(s string, n int) string {
	cost := 0
	for i := 0; i < len(s); i++ {
		if cost += byteCost(s[i]); cost > n {
			return strings.ToValidUTF8(s[:i], "")
		}
	}
	return s
}

// keepEnd returns the longest end of s whose TextCost is at most n.
func keepEnd(s string, n int) string {
	cost := 0
	for i := len(s) - 1; i >= 0; i-- {
		if cost += byteCost(s[i]); cost > n {
			return strings.ToValidUTF8(s[i+1:], "")
		}
	}
	return s
}

// Bounded returns r within the budgets: the platform text and each
// container's message keep their start within MaxPlatformTextBytes and
// MaxContainerMessageBytes, and a result block over MaxResultBlockBytes is
// left out, the platform text saying so and how large it was (the whole
// block stays in the attempt's log). Printed bounds the last lines.
func (r Record) Bounded() Record {
	r.PlatformText = keepStart(r.PlatformText, MaxPlatformTextBytes)
	if r.Containers != nil {
		ends := make([]ContainerEnd, len(r.Containers))
		for i, c := range r.Containers {
			c.Message = keepStart(c.Message, MaxContainerMessageBytes)
			ends[i] = c
		}
		r.Containers = ends
	}
	if TextCost(r.ResultBlock) > MaxResultBlockBytes {
		note := fmt.Sprintf("the result block was %d bytes, more than an exit record carries; the attempt's log holds it", len(r.ResultBlock))
		r.ResultBlock = ""
		if r.PlatformText == "" {
			r.PlatformText = note
		} else {
			r.PlatformText += " (" + note + ")"
		}
	}
	return r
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
// in it was cut to its first rows and a count line (pkg/rowdump), within
// MaxLastLinesBytes (TextCost): lines from the start of the tail are
// dropped, and a last line over the budget keeps its end. Error lines are never cut.
func Printed(log string) (resultBlock, lastLines string) {
	clean, block := validationresult.Split(log)
	lines := strings.Split(strings.TrimRight(rowdump.Cut(clean), "\n"), "\n")
	if len(lines) > workerprotocol.ExitTailLines {
		lines = lines[len(lines)-workerprotocol.ExitTailLines:]
	}
	last := strings.Join(lines, "\n")
	for TextCost(last) > MaxLastLinesBytes && len(lines) > 1 {
		lines = lines[1:]
		last = strings.Join(lines, "\n")
	}
	return block, keepEnd(last, MaxLastLinesBytes)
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
