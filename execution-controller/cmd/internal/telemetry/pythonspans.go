package telemetry

import (
	"encoding/json"
	"io/fs"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// tableLimit is how many bytes the name of a table can have. A query leaves out
// a longer one, so that a send with all its queries fits the port's body limit.
const tableLimit = 1 << 10

// The names the Python runtime gives, beside those of OpenTelemetry, to the spans
// it writes and to the kind of a query it sends.
const (
	pythonCodeStarts = "node code starts"
	pythonQuerySent  = "query sent"
	pythonQueryKind  = "continuo.query.kind"
)

// pythonSpans reads the spans the Python runtime writes into the telemetry
// folder. Each line is one in OpenTelemetry's JSON: a query it sends, a query that
// has ended, or the moment the node's code starts. Version 0.22.0 writes a query
// down only once it has ended.
type pythonSpans struct {
	lines follower
	// recognized says that a line holds one of these three, so the file is the
	// Python runtime's.
	recognized bool
}

func newPythonSpans(folder fs.FS) *pythonSpans {
	return &pythonSpans{lines: follower{folder: folder, name: "python-runtime-spans.jsonl"}}
}

// spansLine is one line of the file.
type spansLine struct {
	ResourceSpans []struct {
		ScopeSpans []struct {
			Spans []pythonSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

// pythonSpan is one span of a line. OpenTelemetry's JSON writes a 64-bit number
// as a text.
type pythonSpan struct {
	// TraceID is the same in the two spans of a query, and no other query has it.
	TraceID    string `json:"traceId"`
	Name       string `json:"name"`
	Start      int64  `json:"startTimeUnixNano,string"`
	End        int64  `json:"endTimeUnixNano,string"`
	Attributes []struct {
		Key   string `json:"key"`
		Value struct {
			Text   string `json:"stringValue"`
			Number *int64 `json:"intValue,string"`
		} `json:"value"`
	} `json:"attributes"`
	Status struct {
		Code tracepb.Status_StatusCode `json:"code"`
	} `json:"status"`
}

// read adds to b the spans the runtime wrote since the last read.
func (p *pythonSpans) read(b *breakdown, at sinceStart) {
	p.lines.read(func(line []byte) {
		var l spansLine
		if json.Unmarshal(line, &l) != nil {
			return
		}
		for _, resource := range l.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, span := range scope.Spans {
					// The runtime reads the clock when a span starts, and measures apart from
					// it how long the span takes.
					took := time.Duration(span.End - span.Start)
					if span.addTo(b, at(time.Unix(0, span.Start), took), took) {
						p.recognized = true
					}
				}
			}
		}
	})
	// The runtime creates the file before it sends a query, so an empty one says
	// that it sent none. One with text but without a span of the runtime says
	// nothing.
	b.runtime = ""
	if p.recognized || p.lines.empty() {
		b.runtime = nodetelemetry.NodeRuntimePython
	}
}

// addTo adds to b what the span tells, and reports whether the runtime writes
// such a span. It started at started and took took.
func (s *pythonSpan) addTo(b *breakdown, started, took time.Duration) bool {
	// The runtime writes the start and the end of every span.
	if s.Start <= 0 || s.End < s.Start {
		return false
	}
	switch s.Name {
	case pythonCodeStarts:
		b.startCode(started)
		return true
	case pythonQuerySent:
		q := s.query(pythonQueryKind, started)
		// Without its trace id the end of the query could not be told from that of
		// another one.
		if q == nil || s.TraceID == "" {
			return false
		}
		b.send(s.TraceID, q)
		return true
	}
	q := s.query(nodetelemetry.AttrDBOperationName, started)
	if q == nil {
		return false
	}
	if !b.endAfter(s.TraceID, took, q.rows, q.failed) {
		b.number(q)
		b.add(q, started+took)
	}
	return true
}

// query is the query the span tells of, sent at sent, with its kind in the
// attribute kindKey. It is nil when the span has no kind, which every query has.
func (s *pythonSpan) query(kindKey string, sent time.Duration) *query {
	q := &query{sent: sent, failed: s.Status.Code == tracepb.Status_STATUS_CODE_ERROR}
	for _, a := range s.Attributes {
		switch a.Key {
		case kindKey:
			q.kind = kindOf(a.Value.Text)
		case nodetelemetry.AttrDBCollectionName:
			if len(a.Value.Text) <= tableLimit {
				q.table = a.Value.Text
			}
		case nodetelemetry.AttrDBResponseReturnedRows:
			q.rows = a.Value.Number
		}
	}
	if q.kind == "" {
		return nil
	}
	return q
}
