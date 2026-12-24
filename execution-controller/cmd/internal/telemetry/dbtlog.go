package telemetry

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// dbtLog reads the log dbt v1 writes into the telemetry folder. Each line is an
// event, as JSON.
type dbtLog struct {
	lines follower
	// pid is the process id of the dbt v1 that started last. Only its events count.
	// Some releases of dbt 1.12 can start a dbt v2, which reads the project for them
	// and writes into the same log. dbt v2 writes the event of a query once the
	// query has ended, and none for its answer.
	pid int
}

// newDbtLog is the log in folder, and nil without a folder.
func newDbtLog(folder string) *dbtLog {
	if folder == "" {
		return nil
	}
	return &dbtLog{lines: follower{folder: os.DirFS(folder), log: "dbt.log"}}
}

// dbtEvent is one line of the log. What data holds depends on the event.
type dbtEvent struct {
	Info struct {
		Name   string    `json:"name"`
		PID    int       `json:"pid"`
		Thread string    `json:"thread"`
		At     time.Time `json:"ts"`
	} `json:"info"`
	Data json.RawMessage `json:"data"`
}

// read adds to b what dbt v1 logged since the last read. at turns the time of an
// event into one counted from when mask started.
func (l *dbtLog) read(b *breakdown, at func(time.Time) time.Duration) {
	l.lines.read(func(line []byte) {
		var e dbtEvent
		if json.Unmarshal(line, &e) != nil {
			return
		}
		if e.Info.Name == "MainReportVersion" {
			l.start(&e, b, at(e.Info.At))
		} else if e.Info.PID == l.pid {
			e.addTo(b, at(e.Info.At))
		}
	})
}

// start notes that a dbt v1 started at at, as e tells. It passes over a dbt of
// another version.
func (l *dbtLog) start(e *dbtEvent, b *breakdown, at time.Duration) {
	var data struct {
		Version string `json:"version"`
	}
	_ = json.Unmarshal(e.Data, &data)
	if !strings.HasPrefix(data.Version, "=1.") {
		return
	}
	// A node's command runs one dbt v1 at a time, so one it ran before has exited.
	b.failAll(at)
	l.pid, b.runtime = e.Info.PID, nodetelemetry.NodeRuntimeDbt
}

// addTo adds to b what the event, one of dbt v1, tells. It happened at at.
func (e *dbtEvent) addTo(b *breakdown, at time.Duration) {
	thread := e.Info.Thread
	switch e.Info.Name {
	case "NodeExecuting":
		b.startCode(at)
	case "SQLQuery":
		var data struct {
			SQL string `json:"sql"`
		}
		_ = json.Unmarshal(e.Data, &data)
		b.send(thread, kindOf(data.SQL), at)
	case "SQLQueryStatus":
		var data struct {
			Status  string  `json:"status"`
			Elapsed float64 `json:"elapsed"`
		}
		_ = json.Unmarshal(e.Data, &data)
		b.answer(thread, at, time.Duration(data.Elapsed*float64(time.Second)), rowsOf(data.Status))
	case "Rollback", "ConnectionClosed", "ConnectionLeftOpen", "ConnectionUsed":
		// dbt has no event for a query that failed. It rolls back, closes the
		// connection or uses it again only when it waits for no answer any more.
		// It does write other events while a query waits: a connection it opens,
		// and each time it tries again.
		b.fail(thread, at)
	}
}

// kindOf is the kind of a query: the first keyword of its SQL, after the
// comments dbt and the node put before it. A word the span list does not name is
// OTHER, so that no other word of the query gets out.
func kindOf(sql string) string {
	for {
		sql = strings.TrimLeft(sql, " \t\r\n(;")
		switch {
		case strings.HasPrefix(sql, "--"):
			_, sql, _ = strings.Cut(sql, "\n")
		case strings.HasPrefix(sql, "/*"):
			_, sql, _ = strings.Cut(sql[2:], "*/")
		default:
			end := strings.IndexFunc(sql, func(r rune) bool { return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r) })
			if end >= 0 {
				sql = sql[:end]
			}
			// The kind is the list's own text: a part of sql would keep all of it
			// in memory.
			for _, kind := range nodetelemetry.DBOperationNameValues {
				if strings.EqualFold(sql, kind) {
					return kind
				}
			}
			return nodetelemetry.DBOperationNameOther
		}
	}
}

// rowsOf is the number of rows in the text with which a query was answered, nil
// when it has none: `INSERT 0 5` and `SELECT 5` from Postgres, `INSERT (1_234
// rows)` from Trino and `OK 5` from DuckDB.
func rowsOf(status string) *int64 {
	status = strings.TrimSuffix(status, " rows)")
	last := strings.TrimPrefix(status[strings.LastIndexByte(status, ' ')+1:], "(")
	rows, err := strconv.ParseInt(strings.ReplaceAll(last, "_", ""), 10, 64)
	if err != nil {
		return nil
	}
	return &rows
}
