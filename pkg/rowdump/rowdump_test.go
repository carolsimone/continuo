package rowdump_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/pkg/rowdump"
)

// rows is n table rows as dbt prints them, one per line.
func rows(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("| %d | user%d@acme.de | DE |", 1000+i, i)
	}
	return out
}

func TestCut_ARunOf10000RowsKeepsItsFirst5RowsAndOneCountLine(t *testing.T) {
	log := strings.Join(append(append([]string{"Running test not_null_customers_email"}, rows(10000)...),
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")

	want := strings.Join(append(append([]string{"Running test not_null_customers_email"}, rows(5)...),
		"… 9,995 more rows like these were cut",
		"Failure in test not_null_customers_email: Got 10000 results"), "\n")
	assert.Equal(t, want, rowdump.Cut(log))
}

func TestCut_NeverCutsAnErrorLineInsideOrNextToARowDump(t *testing.T) {
	cases := []struct{ name, line string }{
		{"a database error shaped like a row", "| 1042 | ERROR: value too long for type character varying(5) | DE |"},
		{"a Python exception shaped like a row", "| 1042 | ValueError: could not convert string to float: 'N/A' | DE |"},
		{"an exception whose class name ends in capitals", "| 1042 | OSError: [Errno 28] No space left on device | DE |"},
		{"an HTTP exception shaped like a row", "| 1042 | HTTPError: 429 Too Many Requests | DE |"},
		{"a dbt test failure", "| 1042 | FAIL 3 not_null_customers_email | DE |"},
		{"a line of another shape", `stg_orders: invalid input syntax for type integer: "N/A"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before, after := rows(30), rows(30)
			log := strings.Join(append(append(append([]string{}, before...), tc.line), after...), "\n")

			want := append([]string{}, before[:5]...)
			want = append(want, "… 25 more rows like these were cut", tc.line)
			want = append(want, after[:5]...)
			want = append(want, "… 25 more rows like these were cut")
			assert.Equal(t, strings.Join(want, "\n"), rowdump.Cut(log))
		})
	}
}

func TestCut_KeepsARunOf20LinesWholeAndCutsARunOf21(t *testing.T) {
	twenty := strings.Join(rows(20), "\n")
	assert.Equal(t, twenty, rowdump.Cut(twenty), "a run of 20 lines is no row dump")

	want := strings.Join(append(rows(5), "… 16 more rows like these were cut"), "\n")
	assert.Equal(t, want, rowdump.Cut(strings.Join(rows(21), "\n")))
}

func TestCut_CutsRowsSeparatedByCommasTabsOrAlignedSpaces(t *testing.T) {
	cases := []struct {
		name string
		row  func(i int) string
	}{
		{"comma-separated", func(i int) string { return fmt.Sprintf("%d,user%d@acme.de,DE", 1000+i, i) }},
		{"tab-separated", func(i int) string { return fmt.Sprintf("%d\tuser%d@acme.de\tDE", 1000+i, i) }},
		{"semicolon-separated", func(i int) string { return fmt.Sprintf("%d;user%d@acme.de;DE", 1000+i, i) }},
		{"a pandas frame", func(i int) string { return fmt.Sprintf("%5d  %6d  user%04d@acme.de  DE", i, 1000+i, i) }},
		{"a pandas frame whose values the Redactor replaced", func(i int) string {
			return fmt.Sprintf("%5d  %6d  [redacted:email:%d]  DE", i, 1000+i, i+1)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lines := make([]string, 40)
			for i := range lines {
				lines[i] = tc.row(i)
			}
			want := strings.Join(append(append([]string{}, lines[:5]...), "… 35 more rows like these were cut"), "\n")
			assert.Equal(t, want, rowdump.Cut(strings.Join(lines, "\n")))
		})
	}
}

func TestCut_KeepsLinesThatAreNoRows(t *testing.T) {
	var starts, oks, columns []string
	for i := range 40 {
		starts = append(starts, fmt.Sprintf("10:00:%02d  %d of 40 START sql view model analytics.model_%02d ..................... [RUN]", i, i+1, i))
		oks = append(oks, fmt.Sprintf("10:00:%02d  %d of 40 OK created sql view model analytics.model_%02d ................ [CREATE VIEW in 0.05s]", i, i+1, i))
		columns = append(columns, fmt.Sprintf("    column_%02d,", i))
	}
	log := strings.Join(append(append(starts, oks...), columns...), "\n")
	assert.Equal(t, log, rowdump.Cut(log), "dbt's progress lines and a column list are no rows")
}

func TestCut_EndsTheCountLineTheWayTheRowsEnd(t *testing.T) {
	crlf := strings.Join(rows(30), "\r\n")
	want := strings.Join(append(rows(5), "… 25 more rows like these were cut"), "\r\n")
	assert.Equal(t, want, rowdump.Cut(crlf), "a run that ends the log")

	crlf += "\r\nDone. PASS=0 ERROR=1"
	want += "\r\nDone. PASS=0 ERROR=1"
	assert.Equal(t, want, rowdump.Cut(crlf), "a run that a line follows")
}

func TestCut_KeepsEveryFrameOfAPythonTraceback(t *testing.T) {
	for _, prefix := range []string{"", "10:31:02  "} {
		lines := []string{prefix + "Traceback (most recent call last):"}
		for i := range 40 {
			lines = append(lines, fmt.Sprintf(`%s  File "/app/nodes/orders/step_%02d.py", line %d, in step_%02d`, prefix, i, 10+i, i))
		}
		lines = append(lines, prefix+"ValueError: could not convert string to float: 'N/A'")
		log := strings.Join(lines, "\n")
		assert.Equal(t, log, rowdump.Cut(log), "a traceback's frames are no rows, with prefix %q", prefix)
	}
}
