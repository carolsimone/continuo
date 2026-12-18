package attempt

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// FileEnd says what became of one file the attempt's recipe names: an input
// the stage-in step staged into the pod, or an output the stage-out step
// staged out of it and the worker handed to execution-controller.
type FileEnd struct {
	// File is the id the recipe gives the file.
	File string
	// Output is true for an output, false for an input.
	Output bool
	// State is a word of the worker_file_state vocabulary.
	State pkgmodel.WorkerFileState
	// Detail says, for a person, why an input was not staged or an output
	// not stored.
	Detail string
	// Location is where execution-controller stored an output.
	Location string
}

// MaxFileDetailBytes bounds a FileEnd's detail, counted as TextCost counts.
const MaxFileDetailBytes = 1 << 10

// stageLinePrefix starts each line the stage-in and stage-out steps print
// for a file: continuo-file <file> <in|out> <state> "<detail>".
const stageLinePrefix = "continuo-file "

// StageLine is the line a stage step prints to say what became of f: its
// id, its direction, its state and its detail, quoted. A FileEnd's location
// is no part of it.
func StageLine(f FileEnd) string {
	direction := "in"
	if f.Output {
		direction = "out"
	}
	return fmt.Sprintf("%s%s %s %s %s", stageLinePrefix, f.File, direction, f.State, strconv.Quote(f.Detail))
}

// maxStageLineBytes bounds a line PrintedFiles reads: a longer line is none a
// stage step printed for a file, and is skipped.
const maxStageLineBytes = 64 << 10

// PrintedFiles reads a stage step's log line by line and returns, in order,
// the files it says what became of: each line StageLine wrote. A line that
// does not parse, names no file, holds a state outside the worker_file_state
// vocabulary or is longer than maxStageLineBytes is left out. An error is a
// read that failed, returned with the files read before it.
func PrintedFiles(log io.Reader) ([]FileEnd, error) {
	r := bufio.NewReaderSize(log, maxStageLineBytes)
	var out []FileEnd
	long := false
	for {
		line, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			long = true
			continue
		}
		if !long {
			if f, ok := parseStageLine(strings.TrimRight(string(line), "\r\n")); ok {
				out = append(out, f)
			}
		}
		long = false
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
	}
}

// parseStageLine reads one line StageLine wrote.
func parseStageLine(line string) (FileEnd, bool) {
	rest, ok := strings.CutPrefix(line, stageLinePrefix)
	if !ok {
		return FileEnd{}, false
	}
	fields := strings.SplitN(rest, " ", 4)
	if len(fields) != 4 || fields[0] == "" || (fields[1] != "in" && fields[1] != "out") {
		return FileEnd{}, false
	}
	detail, err := strconv.Unquote(fields[3])
	f := FileEnd{File: fields[0], Output: fields[1] == "out", State: pkgmodel.WorkerFileState(fields[2]), Detail: detail}
	if err != nil || !f.State.IsValid() {
		return FileEnd{}, false
	}
	return f, true
}
