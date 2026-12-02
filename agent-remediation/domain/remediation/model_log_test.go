package remediation

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cutLine matches the line the cap puts in the middle of a log.
var cutLine = regexp.MustCompile(`^… ([0-9]+) bytes cut from the middle of this log$`)

// compiledSQL is n numbered lines of compiled SQL, none of them a row, each
// about 60 bytes long.
func compiledSQL(n int) []string {
	lines := make([]string, n)
	for i := range n {
		lines[i] = fmt.Sprintf("  select order_id, amount from analytics.orders_%06d where 1=1", i)
	}
	return lines
}

func TestModelLog_KeepsALogUnderTheCapAsItIs(t *testing.T) {
	log := strings.Join(compiledSQL(100), "\n")
	assert.Equal(t, log, ModelLog(log))
}

func TestModelLog_ALogOverTheCapKeepsItsStartAndEndWithOneLineStatingTheBytesCut(t *testing.T) {
	sql := compiledSQL(5000)
	log := strings.Join(append(append([]string{"Running with dbt=1.9.0"}, sql...), "Database Error in model orders (models/orders.sql)"), "\n")
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.Greater(t, len(got), ModelLogCap-200, "the cap keeps as much of the log as fits")
	lines := strings.Split(got, "\n")
	assert.Equal(t, "Running with dbt=1.9.0", lines[0], "the start of the log stays")
	assert.Equal(t, "Database Error in model orders (models/orders.sql)", lines[len(lines)-1], "the end of the log stays")

	var cut []int
	for i, l := range lines {
		if cutLine.MatchString(l) {
			cut = append(cut, i)
		}
	}
	require.Len(t, cut, 1, "one line in the middle states the cut")
	kept := strings.Join(lines[:cut[0]], "\n") + "\n" + strings.Join(lines[cut[0]+1:], "\n")
	assert.True(t, strings.HasPrefix(log, strings.Join(lines[:cut[0]], "\n")+"\n"), "the start is kept in whole lines")
	assert.True(t, strings.HasSuffix(log, "\n"+strings.Join(lines[cut[0]+1:], "\n")), "the end is kept in whole lines")
	n, err := strconv.Atoi(cutLine.FindStringSubmatch(lines[cut[0]])[1])
	require.NoError(t, err)
	assert.Equal(t, len(log)-len(kept), n, "the line states how many bytes were cut")
}

func TestModelLog_CapsALogOfOneLongLineOnRuneBoundaries(t *testing.T) {
	log := strings.Repeat("Größe ", 30000)
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.True(t, utf8.ValidString(got), "no rune is cut in two")
	lines := strings.Split(got, "\n")
	require.Len(t, lines, 3)
	assert.True(t, strings.HasPrefix(log, lines[0]))
	assert.True(t, strings.HasSuffix(log, lines[2]))
	assert.Regexp(t, cutLine, lines[1])
}

func TestModelLog_CutsTheRowDumpsBeforeItCaps(t *testing.T) {
	rows := make([]string, 10000)
	for i := range rows {
		rows[i] = fmt.Sprintf("| %d | user%d@acme.de | DE |", 1000+i, i)
	}
	log := strings.Join(append(rows, "Failure in test not_null_customers_email: Got 10000 results"), "\n")

	got := ModelLog(log)

	want := strings.Join(append(append([]string{}, rows[:5]...), "… 9,995 more rows like these were cut",
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")
	assert.Equal(t, want, got, "a log the cut brings under the cap is not capped")
}

func TestModelLog_KeepsTheEndOfALogWhoseLastLineIsLongerThanHalfTheCap(t *testing.T) {
	last := "ValueError: " + strings.Repeat("x", 40000)
	log := strings.Join(compiledSQL(1000), "\n") + "\n" + last + "\n"
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.True(t, strings.HasSuffix(got, strings.Repeat("x", 1000)+"\n"), "the end of the last line stays")
	assert.True(t, strings.HasPrefix(got, compiledSQL(1)[0]+"\n"), "the start of the log stays")
}

func TestModelLog_KeepsTheStartOfALogThatOpensWithANewlineAndALongLine(t *testing.T) {
	first := "Running with dbt=1.9.0 " + strings.Repeat("y", 40000)
	log := "\n" + first + "\n" + strings.Join(compiledSQL(1000), "\n")
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.True(t, strings.HasPrefix(got, "\nRunning with dbt=1.9.0 yyy"), "the start of the first line stays")
}

func TestModelLog_AddsLinesThatEndTheWayTheLogsLinesDo(t *testing.T) {
	log := strings.Join(compiledSQL(5000), "\r\n")
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.Regexp(t, `\r\n… [0-9]+ bytes cut from the middle of this log\r\n`, got)
}

func TestModelLog_KeepsALongLastLineThatABlankLineOrAShortSummaryFollows(t *testing.T) {
	last := "ValueError: " + strings.Repeat("x", 40000)
	for name, tail := range map[string]string{
		"a blank line":    "\n\n",
		"a short summary": "\nDone. PASS=0 ERROR=1\n",
	} {
		t.Run(name, func(t *testing.T) {
			log := strings.Join(compiledSQL(1000), "\n") + "\n" + last + tail
			require.Greater(t, len(log), ModelLogCap)

			got := ModelLog(log)

			assert.LessOrEqual(t, len(got), ModelLogCap)
			assert.Greater(t, len(got), ModelLogCap-200, "the cap keeps as much of the log as fits")
			assert.True(t, strings.HasSuffix(got, strings.Repeat("x", 1000)+tail), "the end of the long line stays")
		})
	}
}

func TestModelLog_KeepsTheStartOfACRLFLogThatOpensWithABlankLineAndALongLine(t *testing.T) {
	first := "Running with dbt=1.9.0 " + strings.Repeat("y", 40000)
	log := "\r\n" + first + "\r\n" + strings.Join(compiledSQL(1000), "\r\n")
	require.Greater(t, len(log), ModelLogCap)

	got := ModelLog(log)

	assert.LessOrEqual(t, len(got), ModelLogCap)
	assert.True(t, strings.HasPrefix(got, "\r\nRunning with dbt=1.9.0 yyy"), "the start of the first line stays")
	assert.NotContains(t, got, "\r\r\n", "no line ending is doubled")
}

func TestModelLog_NeverKeepsTheCarriageReturnOfACRLFItCutsInTwo(t *testing.T) {
	half := (ModelLogCap - len(capLine(100000)) - 4) / 2
	log := strings.Repeat("a", half-1) + "\r\n" + strings.Repeat("b", 100000)

	got := ModelLog(log)

	assert.NotContains(t, got, "\r\r\n")
	assert.True(t, strings.HasPrefix(got, strings.Repeat("a", half-1)+"\r\n… "))
}
