package attempt

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// Record is the exit record of one attempt: how it ended, in a word, and what
// each container showed. The worker seals it (Sealed) and writes it on the
// attempt's Job before it sends it, and sends it until execution-controller
// answers that it stored it.
type Record struct {
	Attempt string
	// Intent is the number of the intent the record answers: the Run, the Claim
	// the worker adopted the attempt's Job for, or the Claim or the StopRun of
	// an attempt the worker holds nothing of.
	Intent uint64
	// DoneUpTo is the worker's "done up to", set on a record that has no Job
	// to be noted on (a Run that got none, or an unknown attempt's Claim or
	// StopRun), so execution-controller saves it with the record.
	DoneUpTo uint64
	Ending   pkgmodel.WorkerEnding
	// Refusal is why the worker refused the Run, or a required input of its
	// recipe, when Ending is refused.
	Refusal pkgmodel.WorkerRefusal
	// PlatformText is what Kubernetes, or the worker, said about the ending.
	PlatformText string
	Containers   []ContainerEnd
	// Output is how many bytes of output the main container wrote.
	Output []OutputTotal
	// LogLocation is where execution-controller stored its copy of the
	// attempt's log (FailedCopy), which the worker hands over only for an
	// attempt that failed (Failed); empty when none was stored.
	LogLocation string
	// CustomerLog is the address of the attempt's full log in the customer's
	// bucket, empty when no container of the attempt started, and
	// CustomerLogComplete whether that copy is complete there.
	CustomerLog         string
	CustomerLogComplete bool
	// ResultBlock and LastLines are what the pass over the main container's
	// log found (Printed).
	ResultBlock string
	// ResultBlockBytes is the size of a result block of the main container
	// too large for the pass to hold (Printed.ResultBlockBytes), which
	// Bounded notes and clears: it is no part of the sealed record.
	ResultBlockBytes int
	LastLines        string
	JobSucceeded     bool
	// Files says what became of each file the recipe names: each input the
	// stage-in step reported on, then each output but an optional one the
	// containers did not write.
	Files []FileEnd
	// Telemetry is the attempt's moments, on the worker's clock, where its pod
	// ran and how much memory it might use, and NodeTelemetry what the rest of
	// its node telemetry adds up to. ClockOffset is how far that clock was off
	// when the worker sealed the record: a worker that restarts on another
	// machine has another clock.
	Telemetry     Telemetry
	NodeTelemetry pkgmodel.NodeTelemetry
	ClockOffset   clock.Reading
	// Runtime is the runtime that ran the node, as its pod told it, empty when it did
	// not. It is for node telemetry export alone: the worker does not send it to
	// execution-controller.
	Runtime pkgmodel.NodeRuntime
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
	// ResultBlock is the text an init container printed between the result
	// block markers; the main container's is the record's ResultBlock.
	ResultBlock string
	// ResultBlockBytes is the size of an init container's result block too
	// large for the pass over its log to hold, which Bounded notes and
	// clears: it is no part of the sealed record.
	ResultBlockBytes int
}

// OutputTotal is how many bytes of output a container wrote, and whether all
// of them could be read.
type OutputTotal struct {
	Container string
	Bytes     uint64
	Complete  bool
}

// The budgets of a record's free text, counted in the bytes each takes once
// escaped in a quoted string (TextCost), and of its query list (QueryCost),
// which keep a sealed record far below the 256 KiB Kubernetes allows for all of a
// Job's annotations.
const (
	MaxLastLinesBytes        = 32 << 10
	MaxResultBlockBytes      = 96 << 10
	MaxPlatformTextBytes     = 8 << 10
	MaxContainerMessageBytes = 2 << 10
	// MaxResultBlocksBytes is what every result block of the record takes
	// together, the main container's (within MaxResultBlockBytes) and the
	// init containers', which share what the main container's leaves.
	MaxResultBlocksBytes = 128 << 10
	// MaxQueryListBytes is what the queries of the attempt's query list take
	// together, about 300 of them.
	MaxQueryListBytes = 16 << 10
)

// TextCost is how many bytes s takes escaped in a quoted string: six for a
// control character, a byte that is not valid UTF-8 (written as \ufffd) and
// the line and paragraph separators U+2028 and U+2029, two for a quote or a
// backslash, and its own bytes for any other character.
func TextCost(s string) int {
	n := 0
	for i := 0; i < len(s); {
		c, size := runeCost(s[i:])
		n, i = n+c, i+size
	}
	return n
}

// runeCost is the escaped cost of the character s starts with, and its size
// in bytes.
func runeCost(s string) (cost, size int) {
	r, size := utf8.DecodeRuneInString(s)
	switch {
	case r == utf8.RuneError && size == 1, r < 0x20, r == '\u2028', r == '\u2029':
		return 6, size
	case r == '"' || r == '\\':
		return 2, size
	}
	return size, size
}

// QueryCost is how many bytes q takes at most in the record on the Job: its kind
// and its table quoted, its numbers, a time in microseconds, and what stands
// between them.
func QueryCost(q pkgmodel.ListedQuery) int {
	const quotesAndSeparators = 14
	rows := len("null")
	if q.Rows != nil {
		rows = digits(*q.Rows)
	}
	return digits(q.Position) + TextCost(q.Kind) + TextCost(q.Table) + digits(q.SentAfter.Microseconds()) + digits(q.Time.Microseconds()) + rows + quotesAndSeparators
}

// digits is how many characters n has written down.
func digits(n int64) int { return len(strconv.FormatInt(n, 10)) }

// keepStart returns the longest start of s, valid UTF-8, whose TextCost is
// at most n.
func keepStart(s string, n int) string {
	s = strings.ToValidUTF8(s, "\ufffd")
	cost := 0
	for i := 0; i < len(s); {
		c, size := runeCost(s[i:])
		if cost += c; cost > n {
			return s[:i]
		}
		i += size
	}
	return s
}

// keepEnd returns the longest end of s, valid UTF-8, whose TextCost is at
// most n.
func keepEnd(s string, n int) string {
	s = strings.ToValidUTF8(s, "\ufffd")
	cost := 0
	for i := len(s); i > 0; {
		_, size := utf8.DecodeLastRuneInString(s[:i])
		c, _ := runeCost(s[i-size:])
		if cost += c; cost > n {
			return s[i:]
		}
		i -= size
	}
	return s
}

// Bounded returns r within the budgets: the platform text and each
// container's message keep their start within MaxPlatformTextBytes and
// MaxContainerMessageBytes; a main container's result block over
// MaxResultBlockBytes, or one the pass over its log could not hold
// (ResultBlockBytes), is left out, the platform text saying so and how large
// it was (the whole block stays in the attempt's log); and the init
// containers' result blocks are kept, in the order the containers run, while
// together they fit what the main container's block leaves of
// MaxResultBlocksBytes, each one that does not fit, or that the pass could
// not hold, left out, the platform text naming its container. A main
// container's end carries no result block, each file's detail keeps its
// start within MaxFileDetailBytes, and no ResultBlockBytes is left set. The
// query list keeps its slowest queries within MaxQueryListBytes. The
// pass over a log bounds the last lines (Printed).
func (r Record) Bounded() Record {
	r.PlatformText = keepStart(r.PlatformText, MaxPlatformTextBytes)
	r.NodeTelemetry.Queries = telemetry.SlowestWithin(r.NodeTelemetry.Queries, MaxQueryListBytes, QueryCost)
	if r.Files != nil {
		files := make([]FileEnd, len(r.Files))
		for i, f := range r.Files {
			f.Detail = keepStart(f.Detail, MaxFileDetailBytes)
			files[i] = f
		}
		r.Files = files
	}
	var notes []string
	r.ResultBlock = strings.ToValidUTF8(r.ResultBlock, "\ufffd")
	switch {
	case r.ResultBlockBytes > 0:
		notes = append(notes, blockLeftOut(r.ResultBlockBytes))
		r.ResultBlock = ""
	case TextCost(r.ResultBlock) > MaxResultBlockBytes:
		notes = append(notes, blockLeftOut(len(r.ResultBlock)))
		r.ResultBlock = ""
	}
	r.ResultBlockBytes = 0
	if r.Containers != nil {
		ends := make([]ContainerEnd, len(r.Containers))
		initBudget := MaxResultBlocksBytes - TextCost(r.ResultBlock)
		for i, c := range r.Containers {
			c.Message = keepStart(c.Message, MaxContainerMessageBytes)
			c.ResultBlock = strings.ToValidUTF8(c.ResultBlock, "\ufffd")
			switch cost := TextCost(c.ResultBlock); {
			case !c.Init:
				c.ResultBlock = ""
			case c.ResultBlockBytes > 0:
				notes = append(notes, initBlockLeftOut(c.Name, c.ResultBlockBytes))
				c.ResultBlock = ""
			case cost > initBudget:
				notes = append(notes, initBlockLeftOut(c.Name, len(c.ResultBlock)))
				c.ResultBlock = ""
			default:
				initBudget -= cost
			}
			c.ResultBlockBytes = 0
			ends[i] = c
		}
		r.Containers = ends
	}
	for _, note := range notes {
		if r.PlatformText == "" {
			r.PlatformText = note
		} else {
			r.PlatformText += " (" + note + ")"
		}
	}
	return r
}

// blockLeftOut is the note of a main container's result block of size bytes
// that the record leaves out.
func blockLeftOut(size int) string {
	return fmt.Sprintf("the result block was %d bytes, more than an exit record carries; the attempt's log holds it", size)
}

// initBlockLeftOut is the note of an init container's result block of size
// bytes that the record leaves out.
func initBlockLeftOut(container string, size int) string {
	return fmt.Sprintf("the result block of init container %s was %d bytes, more than an exit record carries", container, size)
}

// mainEnded returns the pod whose main container ended, nil while none has.
func (o Observation) mainEnded() *Pod {
	for i := range o.Pods {
		if o.Pods[i].Main.Terminated {
			return &o.Pods[i]
		}
	}
	return nil
}

// MainEnd returns how the main container of the attempt ended, nil when o shows
// no end of it. An end with no time is one nobody saw: Kubernetes writes it for
// a container it lost, and for one that never started when its pod is deleted.
func (o Observation) MainEnd() *ContainerEnd {
	p := o.mainEnded()
	if p == nil || p.Main.FinishedAt == nil {
		return nil
	}
	end := endOf(p.Main, false)
	return &end
}

// ContainerEnds returns every container of the pod that decides the
// attempt, init containers first: the pod whose main container terminated,
// else the first pod. When o shows no pod, as once Kubernetes deleted it, it
// returns seen alone, the MainEnd an earlier read of the attempt showed, and
// none when no read showed one.
func (o Observation) ContainerEnds(seen *ContainerEnd) []ContainerEnd {
	if len(o.Pods) == 0 {
		if seen == nil {
			return nil
		}
		return []ContainerEnd{*seen}
	}
	pod := o.mainEnded()
	if pod == nil {
		pod = &o.Pods[0]
	}
	ends := make([]ContainerEnd, 0, len(pod.Inits)+1)
	for _, c := range pod.Inits {
		ends = append(ends, endOf(c, true))
	}
	return append(ends, endOf(pod.Main, false))
}

// KilledAtOnce reports whether the attempt's main container was killed with no
// time for anything first: by SIGKILL, as the kernel does to one that takes too
// much memory, or with its machine, so that nobody saw it end. Its telemetry
// process then made no last send.
func (r Record) KilledAtOnce() bool {
	return !slices.ContainsFunc(r.Containers, func(c ContainerEnd) bool { return !c.Init && c.Terminated && c.ExitCode != exitSIGKILL })
}

// Measured returns r with the attempt's node telemetry: its moments t, on the
// worker's clock, which is off by c, and what taken adds up to for the way r says
// the main container ended. With no breakdown r does not say when the node's code
// started: that moment divides the runtime's time, and nobody knows how it splits
// up.
func (r Record) Measured(t Telemetry, taken *telemetry.Taken, c clock.Reading) Record {
	r.Telemetry, r.NodeTelemetry, r.Runtime = t, taken.Final(r.KilledAtOnce()), taken.Program()
	if !r.NodeTelemetry.HasBreakdown() {
		r.Telemetry.CodeStartedAt = time.Time{}
	}
	// The record on the Job has it in microseconds.
	r.ClockOffset = clock.Reading{Offset: c.Offset.Round(time.Microsecond), Known: c.Known}
	return r
}

func endOf(c Container, init bool) ContainerEnd {
	return ContainerEnd{Name: c.Name, Init: init, Terminated: c.Terminated, ExitCode: c.ExitCode,
		Reason: c.Reason, Message: c.Message, StartedAt: c.StartedAt, FinishedAt: c.FinishedAt}
}

// lastLines returns the last lines of text, which holds no row dump and no
// result block and ends in no line ending: its last
// workerprotocol.ExitTailLines lines within MaxLastLinesBytes (TextCost),
// lines from the start of the tail dropped first, and a last line over the
// budget keeping its end.
func lastLines(text string) string {
	lines := strings.Split(text, "\n")
	if len(lines) > workerprotocol.ExitTailLines {
		lines = lines[len(lines)-workerprotocol.ExitTailLines:]
	}
	last := strings.Join(lines, "\n")
	for TextCost(last) > MaxLastLinesBytes && len(lines) > 1 {
		lines = lines[1:]
		last = strings.Join(lines, "\n")
	}
	return keepEnd(last, MaxLastLinesBytes)
}

// Sealed returns r with its digest: a SHA-256 of everything the record says,
// so a record sent again is recognised and one that changed is not.
func (r Record) Sealed() Record {
	h := sha256.New()
	// A hash never fails a write.
	field := func(v any) { _, _ = fmt.Fprintf(h, "%q\x00", fmt.Sprint(v)) }
	for _, v := range []any{workerprotocol.ExitVersion, r.Attempt, r.Intent, r.DoneUpTo, r.Ending, r.Refusal, r.PlatformText,
		r.LogLocation, r.ResultBlock, r.LastLines, r.JobSucceeded, r.CustomerLog, r.CustomerLogComplete} {
		field(v)
	}
	for _, c := range r.Containers {
		for _, v := range []any{c.Name, c.Init, c.Terminated, c.ExitCode, c.Reason, c.Message, c.ResultBlock} {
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
	for _, f := range r.Files {
		for _, v := range []any{f.File, f.Output, f.State, f.Detail, f.Location} {
			field(v)
		}
	}
	field(r.Telemetry.PodName)
	field(r.Telemetry.MachineName)
	field(r.Telemetry.MemoryLimitBytes)
	for _, at := range r.Telemetry.moments() {
		timeField(h, at)
	}
	field(r.ClockOffset.Known)
	field(r.ClockOffset.Offset)
	field(r.Runtime)
	n := r.NodeTelemetry
	for _, v := range []any{valueOf(n.CPUTime), valueOf(n.MemoryPeakBytes), valueOf(n.RuntimeStart), valueOf(n.WarehouseTime), valueOf(n.RuntimeWork)} {
		field(v)
	}
	for _, t := range n.QueryTotals {
		for _, v := range []any{t.Kind, t.Count, t.Time, valueOf(t.Rows)} {
			field(v)
		}
	}
	for _, q := range n.Queries {
		for _, v := range []any{q.Position, q.Kind, q.Table, q.SentAfter, q.Time, valueOf(q.Rows), q.BeforeCodeStart, q.Failed} {
			field(v)
		}
	}
	r.Digest = "sha256:" + hex.EncodeToString(h.Sum(nil))
	return r
}

// valueOf is the number p points at, nil when it is missing.
func valueOf[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func timeField(h hash.Hash, t *time.Time) {
	if t == nil {
		_, _ = fmt.Fprint(h, "-\x00")
		return
	}
	_, _ = fmt.Fprintf(h, "%s\x00", t.UTC().Format(time.RFC3339Nano))
}
