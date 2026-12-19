package attempt_test

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pass hands log to a Pass in pieces of size bytes and returns what it found
// and the failed-log copy it wrote.
func pass(t *testing.T, log string, size int) (attempt.Printed, string) {
	t.Helper()
	var copied bytes.Buffer
	p := attempt.NewPass(&copied)
	for b := []byte(log); len(b) > 0; {
		n := min(size, len(b))
		written, err := p.Write(b[:n])
		require.NoError(t, err)
		require.Equal(t, n, written)
		b = b[n:]
	}
	printed, err := p.End()
	require.NoError(t, err)
	return printed, copied.String()
}

// printedOf is what one pass over the whole log finds.
func printedOf(t *testing.T, log string) attempt.Printed {
	t.Helper()
	printed, _ := pass(t, log, len(log)+1)
	return printed
}

// block is a result block between the markers.
func block(json string) string {
	return validationresult.SentinelBegin + "\n" + json + "\n" + validationresult.SentinelEnd
}

// A failing attempt that prints a long row dump before its error: the
// record's last lines hold the dump's first 5 rows, the count line and the
// error line, never the rows that crowd the error out.
func TestTheLastLinesCutALongRowDumpAndKeepTheError(t *testing.T) {
	var lines []string
	lines = append(lines, "Running with dbt=1.9.1", "| id | amount |")
	for i := 1; i <= 1000; i++ {
		lines = append(lines, fmt.Sprintf("| %d | %d |", i, i*10))
	}
	lines = append(lines, "Database Error in model fct_orders: division by zero")

	got := strings.Split(printedOf(t, strings.Join(lines, "\n")).LastLines, "\n")

	assert.LessOrEqual(t, len(got), workerprotocol.ExitTailLines)
	assert.Equal(t, []string{"Running with dbt=1.9.1", "| id | amount |", "| 1 | 10 |", "| 2 | 20 |", "| 3 | 30 |", "| 4 | 40 |",
		"… 996 more rows like these were cut", "Database Error in model fct_orders: division by zero"}, got)
}

// The last lines are the last 50 of a long log without row dumps.
func TestTheLastLinesAreTheLast50(t *testing.T) {
	var lines []string
	for i := 1; i <= 80; i++ {
		lines = append(lines, fmt.Sprintf("step %d done", i))
	}
	got := strings.Split(printedOf(t, strings.Join(lines, "\n")+"\n").LastLines, "\n")
	require.Len(t, got, workerprotocol.ExitTailLines)
	assert.Equal(t, "step 31 done", got[0])
	assert.Equal(t, "step 80 done", got[49])
}

// The result block the container printed travels as it is, and stays out of
// the last lines, whose lines before and after the block join.
func TestTheResultBlockTravelsApart(t *testing.T) {
	json := `{"schema_version":1,"status":"failed","message":"bad"}`
	printed := printedOf(t, "before\n"+block(json)+"\nafter")
	assert.Equal(t, json, printed.ResultBlock)
	assert.Equal(t, "before\n\nafter", printed.LastLines)
	assert.Zero(t, printed.ResultBlockBytes)
}

// A log's last lines keep the end of the log within their budget, however
// long its lines.
func TestTheLastLinesKeepTheEndOfTheLogWithinTheirBudget(t *testing.T) {
	long := strings.Repeat("x", 10_000)
	var lines []string
	for i := range 50 {
		lines = append(lines, fmt.Sprintf("%02d %s", i, long))
	}
	last := printedOf(t, strings.Join(lines, "\n")).LastLines
	assert.LessOrEqual(t, attempt.TextCost(last), attempt.MaxLastLinesBytes)
	assert.True(t, strings.HasPrefix(last, "49 ") || strings.Contains(last, "\n49 "), "the end of the log stays")

	one := "start\n" + strings.Repeat("y", 100<<10) + "z"
	last = printedOf(t, one).LastLines
	assert.Equal(t, attempt.MaxLastLinesBytes, attempt.TextCost(last), "a last line over the budget keeps its end")
	assert.True(t, strings.HasSuffix(last, "yz"))
}

// A log that ends in more line endings than the last lines hold still gives
// its last lines.
func TestALogThatEndsInManyLineEndingsKeepsItsLastLines(t *testing.T) {
	printed := printedOf(t, "first\nsecond"+strings.Repeat("\n", 100<<10))
	assert.Equal(t, "first\nsecond", printed.LastLines)
}

// The failed-log copy keeps the first 5 rows of a run of 10,000 and one count
// line in place of the rest, and the error line after them.
func TestTheFailedCopyKeeps5RowsOfARowDumpAndItsErrorLine(t *testing.T) {
	rows := tableRows(10000)
	log := strings.Join(append(append([]string{"Running node fct_customers"}, rows...),
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")

	_, copied := pass(t, log, 4096)

	assert.Equal(t, append(append([]string{"Running node fct_customers"}, rows[:5]...),
		"… 9,995 more rows like these were cut",
		"Failure in test not_null_customers_email: Got 10000 results"), strings.Split(copied, "\n"))
}

// The result block a container printed between the markers stays whole in
// the failed-log copy, even when it holds many lines of the same shape, so
// execution-controller reads it from the copy as the container printed it;
// the rows on each side of it are cut apart.
func TestTheFailedCopyKeepsTheResultBlockWhole(t *testing.T) {
	var lines []string
	for i := range 40 {
		lines = append(lines, fmt.Sprintf(`  "check_%d": "failed",`, i))
	}
	before, after := tableRows(30), tableRows(30)
	whole := block("{\n" + strings.Join(lines, "\n") + "\n}")
	log := strings.Join(before, "\n") + "\n" + whole + "\n" + strings.Join(after, "\n")

	printed, copied := pass(t, log, 64)

	assert.Contains(t, copied, "\n"+whole+"\n", "the block between the markers is the container's own")
	assert.Equal(t, 2, strings.Count(copied, "… 25 more rows like these were cut"), "the rows before and after the block are cut")
	assert.Equal(t, "{\n"+strings.Join(lines, "\n")+"\n}", printed.ResultBlock)
}

// A log with no row dump is its failed-log copy as it is.
func TestTheFailedCopyOfALogWithNoRowDumpIsTheLog(t *testing.T) {
	log := "Running with dbt=1.9.1\nDatabase Error in model fct_orders: division by zero\n"
	_, copied := pass(t, log, 5)
	assert.Equal(t, log, copied)
}

// What the pass finds does not depend on the pieces it is handed: a marker
// split across two pieces is still found.
func TestThePassFindsTheSameWhateverThePieces(t *testing.T) {
	logs := map[string]string{
		"a block between rows":     strings.Join(tableRows(30), "\n") + "\n" + block(`{"status":"error"}`) + "\n" + strings.Join(tableRows(30), "\n"),
		"a block that ends it":     "Running\n" + block(`{"status":"success"}`) + "\n",
		"a block inside a line":    "before " + block("{}") + " after\n",
		"a marker that repeats":    "====CONTINUO_VALIDATION_RESULT_BEGIN===" + strings.Repeat("=", 40) + "\n" + block("{}"),
		"an end before a begin":    validationresult.SentinelEnd + "\n" + block(`{"a":1}`),
		"no block":                 strings.Join(tableRows(50), "\r\n") + "\r\n",
		"a begin and no end":       "line\n" + validationresult.SentinelBegin + "\n" + strings.Join(tableRows(30), "\n"),
		"half a marker at the end": "line\n===CONTINUO_VALIDATION",
	}
	for name, log := range logs {
		wantPrinted, wantCopy := pass(t, log, len(log)+1)
		assert.Equal(t, uint64(len(log)), wantPrinted.Bytes, name)
		for _, size := range []int{1, 2, 3, 37, 38, 64} {
			printed, copied := pass(t, log, size)
			assert.Equal(t, wantPrinted, printed, "%s, in pieces of %d bytes", name, size)
			assert.Equal(t, wantCopy, copied, "%s, in pieces of %d bytes", name, size)
		}
	}
}

// The pass finds the result block execution-controller finds in the same log
// and in the failed-log copy (validationresult.Split): the first begin marker
// and the first end marker that starts after that begin marker ends, and none
// when an end marker comes before every begin marker, so the record and the
// failed-log copy never disagree about a block.
func TestThePassFindsTheBlockExecutionControllerFinds(t *testing.T) {
	json := `{"status":"error"}`
	// An end marker that starts in the last 3, 2 or 1 characters of the begin
	// marker, which ends in "===".
	endInsideTheBegin := map[string]string{
		"3": validationresult.SentinelBegin + strings.TrimPrefix(validationresult.SentinelEnd, "==="),
		"2": validationresult.SentinelBegin + strings.TrimPrefix(validationresult.SentinelEnd, "=="),
		"1": validationresult.SentinelBegin + strings.TrimPrefix(validationresult.SentinelEnd, "="),
	}
	logs := map[string]string{
		"no markers":                     "Running\nDone\n",
		"a block":                        "Running\n" + block(json) + "\nDone\n",
		"an end marker before the block": "Running\n" + validationresult.SentinelEnd + "\n" + block(json) + "\nDone\n",
		"an end marker and no begin":     "Running\n" + validationresult.SentinelEnd + "\nDone\n",
		"two blocks":                     block(json) + "\n" + block(`{"status":"success"}`) + "\n",
		"a begin marker and no end":      "Running\n" + validationresult.SentinelBegin + "\n" + json + "\n",
		"an end marker that runs into the begin marker": "Running\n" + strings.TrimSuffix(validationresult.SentinelEnd, "===") +
			validationresult.SentinelBegin + "\n" + json + "\n" + validationresult.SentinelEnd + "\n",
	}
	withABlock := map[string]bool{"a block": true, "two blocks": true}
	for shared, markers := range endInsideTheBegin {
		logs["an end marker inside the begin marker, sharing "+shared] = "Running\n" + markers + "\n" + json + "\n"
		later := "an end marker inside the begin marker, sharing " + shared + ", then an end marker"
		logs[later] = "Running\n" + markers + "\n" + json + "\n" + validationresult.SentinelEnd + "\nDone\n"
		withABlock[later] = true
	}
	for name, log := range logs {
		_, want := validationresult.Split(log)
		assert.Equal(t, withABlock[name], want != "", "%s: whether the log holds a block", name)
		for _, size := range []int{1, 7, len(log) + 1} {
			printed, copied := pass(t, log, size)
			assert.Equal(t, want, printed.ResultBlock, "%s, in pieces of %d bytes", name, size)
			_, fromCopy := validationresult.Split(copied)
			assert.Equal(t, want, fromCopy, "%s: the block in the failed-log copy, in pieces of %d bytes", name, size)
		}
	}
	printed, copied := pass(t, "Running\n"+validationresult.SentinelEnd+"\n"+block(json)+"\n", 5)
	assert.Equal(t, "Running\n"+validationresult.SentinelEnd+"\n"+block(json), printed.LastLines,
		"with no block, the markers are lines like any other")
	assert.Equal(t, "Running\n"+validationresult.SentinelEnd+"\n"+block(json)+"\n", copied)
}

// A result block larger than the record's result blocks may take together
// is not held: the pass gives its size, and the failed-log copy holds it
// whole.
func TestABlockTooLargeToHoldGivesItsSize(t *testing.T) {
	json := `{"message":"` + strings.Repeat("m", 200<<10) + `"}`
	log := "before\n" + block(json) + "\nafter"
	printed, copied := pass(t, log, 4096)
	assert.Empty(t, printed.ResultBlock)
	assert.Equal(t, len(json)+2, printed.ResultBlockBytes, "the block's bytes between the markers")
	assert.Equal(t, log, copied)
	assert.Equal(t, "before\n\nafter", printed.LastLines)
}

// A begin marker with no end marker after it starts no block: the lines after
// it are the log's last lines, and the failed-log copy holds them as they
// were printed.
func TestABeginMarkerWithNoEndIsNoBlock(t *testing.T) {
	log := "Running\n" + validationresult.SentinelBegin + "\n{\"status\":\n" + "killed here"
	printed, copied := pass(t, log, 7)
	assert.Empty(t, printed.ResultBlock)
	assert.Equal(t, log, printed.LastLines)
	assert.Equal(t, log, copied)
}

// The text after a begin marker that no end marker follows is no result
// block, so its row dumps are cut like any other's, in the failed-log copy
// and in the last lines: a container killed after it printed the marker
// leaves no rows of customer data whole.
func TestRowsAfterABeginMarkerWithNoEndAreCut(t *testing.T) {
	rows := tableRows(30)
	log := "Running\n" + validationresult.SentinelBegin + "\n" + strings.Join(rows, "\n") + "\n"
	want := "Running\n" + validationresult.SentinelBegin + "\n" + strings.Join(rows[:5], "\n") + "\n… 25 more rows like these were cut\n"
	for _, size := range []int{1, 7, len(log) + 1} {
		printed, copied := pass(t, log, size)
		assert.Equal(t, want, copied, "in pieces of %d bytes", size)
		assert.Equal(t, strings.TrimSuffix(want, "\n"), printed.LastLines, "in pieces of %d bytes", size)
		assert.Empty(t, printed.ResultBlock)
	}

	large := "Running\n" + validationresult.SentinelBegin + "\n" + strings.Repeat(strings.Join(tableRows(30), "\n")+"\nnext\n", 2000)
	_, copied := pass(t, large, 4096)
	assert.Equal(t, 2000*5, strings.Count(copied, "@acme.de"), "a region past what a pass holds is cut too")
}

// A pass holds no more of a log that ends in line endings after a begin
// marker with no end than of any other: its last lines hold the line endings
// within their budget.
func TestLineEndingsBeforeABeginMarkerWithNoEndAreBounded(t *testing.T) {
	log := []byte("Running" + strings.Repeat("\n", 10<<20) + validationresult.SentinelBegin + "\nkilled")
	var copied countingWriter
	var printed attempt.Printed
	used := allocated(func() {
		p := attempt.NewPass(&copied)
		for b := log; len(b) > 0; b = b[min(32<<10, len(b)):] {
			_, _ = p.Write(b[:min(32<<10, len(b))])
		}
		printed, _ = p.End()
	})
	if !raceEnabled {
		assert.Less(t, used, uint64(1<<20), "bytes allocated")
	}
	assert.True(t, strings.HasSuffix(printed.LastLines, "\n"+validationresult.SentinelBegin+"\nkilled"))
}

// countingWriter counts the bytes written to it and keeps none.
type countingWriter struct{ n int }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	return len(p), nil
}

// A 10 MB log, handed over in pieces of 32 KiB, goes through the pass holding
// no whole copy of it: the pass finds its result block, its last lines and
// its byte total, writes the failed-log copy with its row dump cut, and
// allocates less than 1 MiB in all, which a whole copy of the log would pass.
func TestThePassHoldsNoWholeCopyOfALoudLog(t *testing.T) {
	var log bytes.Buffer
	for i := 0; log.Len() < 10<<20; i++ {
		fmt.Fprintf(&log, "%05d %s\n", i, strings.Repeat("shout ", 170))
		if i == 5000 {
			log.WriteString(strings.Join(tableRows(10000), "\n") + "\n")
		}
	}
	log.WriteString("Runtime Error in model loud_model: the shout stopped\n" + block(`{"status":"error"}`) + "\n")
	data := log.Bytes()

	copied := endWriter{keep: 1 << 10}
	var printed attempt.Printed
	var endErr error
	used := allocated(func() {
		p := attempt.NewPass(&copied)
		for b := data; len(b) > 0; {
			n := min(32<<10, len(b))
			_, _ = p.Write(b[:n])
			b = b[n:]
		}
		printed, endErr = p.End()
	})

	require.NoError(t, endErr)
	if !raceEnabled {
		assert.Less(t, used, uint64(1<<20), "bytes allocated to pass over %d bytes", len(data))
	}
	assert.Equal(t, uint64(len(data)), printed.Bytes)
	assert.Equal(t, `{"status":"error"}`, printed.ResultBlock)
	lines := strings.Split(printed.LastLines, "\n")
	assert.Equal(t, "Runtime Error in model loud_model: the shout stopped", lines[len(lines)-1])
	assert.LessOrEqual(t, len(lines), workerprotocol.ExitTailLines)
	assert.LessOrEqual(t, attempt.TextCost(printed.LastLines), attempt.MaxLastLinesBytes)
	assert.Less(t, copied.n, len(data)-9000*30, "the row dump was cut out of the failed-log copy")
	assert.True(t, strings.HasSuffix(string(copied.end), "\n"+block(`{"status":"error"}`)+"\n"), "the copy ends in the block, whole")
}

// endWriter counts the bytes written to it and keeps the last keep of them.
type endWriter struct {
	n, keep int
	end     []byte
}

func (w *endWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	if w.end == nil {
		w.end = make([]byte, 0, 2*w.keep)
	}
	if len(p) >= w.keep {
		w.end = append(w.end[:0], p[len(p)-w.keep:]...)
		return len(p), nil
	}
	if len(w.end)+len(p) > cap(w.end) {
		w.end = append(w.end[:0], w.end[len(w.end)-(w.keep-len(p)):]...)
	}
	w.end = append(w.end, p...)
	return len(p), nil
}

// allocated returns the bytes Go allocated while f ran.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A failed-log copy the disk refuses leaves what the pass finds for the
// record: End returns the copy's error beside it.
func TestACopyThatCannotBeWrittenLeavesTheRecordsFacts(t *testing.T) {
	p := attempt.NewPass(refusingWriter{})
	_, err := p.Write([]byte("Running\n" + block(`{"status":"error"}`) + "\nDatabase Error: boom\n"))
	require.NoError(t, err, "the pass goes on")
	printed, err := p.End()
	assert.ErrorIs(t, err, errNoSpace)
	assert.Equal(t, `{"status":"error"}`, printed.ResultBlock)
	assert.Equal(t, "Running\n\nDatabase Error: boom", printed.LastLines)
}

var errNoSpace = errors.New("no space left on device")

type refusingWriter struct{}

func (refusingWriter) Write([]byte) (int, error) { return 0, errNoSpace }
