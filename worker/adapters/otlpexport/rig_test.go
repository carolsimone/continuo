package otlpexport_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/worker/adapters/otlpexport"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports/spanreceivertest"
)

// request is one request that came to an address, and the status it answered: 0 when
// it answered none.
type request struct {
	*http.Request
	body   []byte
	status int
}

// address is an OpenTelemetry receiver over HTTP: a real HTTP server that keeps what
// came and answers as a test says.
type address struct {
	*httptest.Server
	mu     sync.Mutex
	answer http.HandlerFunc
	got    []*request
}

func newAddress(t *testing.T, answer http.HandlerFunc) *address {
	t.Helper()
	a := &address{answer: answer}
	a.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		came := &request{Request: r, body: body}
		a.mu.Lock()
		a.got = append(a.got, came)
		answer := a.answer
		a.mu.Unlock()
		answer(&noting{ResponseWriter: w, address: a, of: came}, r)
	}))
	t.Cleanup(a.Close)
	return a
}

// noting notes the status that answers a request.
type noting struct {
	http.ResponseWriter
	address *address
	of      *request
}

func (n *noting) WriteHeader(status int) {
	n.address.mu.Lock()
	n.of.status = status
	n.address.mu.Unlock()
	n.ResponseWriter.WriteHeader(status)
}

func (a *address) set(answer http.HandlerFunc) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answer = answer
}

func (a *address) requests() []*request {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.got)
}

// answers answers with status, with body, and with headers given as names and values.
func answers(status int, body string, headers ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		for i := 0; i < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// oneRefused is the answer of a receiver that refused one span and says why: in
// protobuf, field 1 (partial_success) with field 1 (rejected_spans) 1 and field 2
// (error_message) "quota".
const oneRefused = "\x0a\x09\x08\x01\x12\x05quota"

func newSender(t *testing.T, endpoint, headersDir string) *otlpexport.Sender {
	t.Helper()
	s, err := otlpexport.New(endpoint, headersDir)
	require.NoError(t, err)
	return s
}

// scripted is the sender with an address that answers as the contract asks.
type scripted struct {
	*otlpexport.Sender
	t       *testing.T
	address *address
}

func (s scripted) Set(answer spanreceivertest.Answer) {
	switch answer {
	case spanreceivertest.Takes:
		s.address.set(answers(200, ""))
	case spanreceivertest.TakesAllButOne:
		s.address.set(answers(200, oneRefused))
	case spanreceivertest.Refuses:
		s.address.set(answers(400, "bad request"))
	case spanreceivertest.IsBusy:
		s.address.set(answers(503, "", "Retry-After", "7"))
	case spanreceivertest.IsAway:
		s.address.Close()
	case spanreceivertest.Hangs:
		s.address.set(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	}
}

func (s scripted) Took() (out []telemetryexport.Trace) {
	for _, r := range s.address.requests() {
		if r.status == http.StatusOK {
			out = append(out, readBack(s.t, r.body)...)
		}
	}
	return out
}

func (s scripted) Asked() int { return len(s.address.requests()) }

// spansOf are the spans of the body of a request.
func spansOf(t *testing.T, body []byte) []*tracepb.Span {
	t.Helper()
	var data tracepb.TracesData
	require.NoError(t, proto.Unmarshal(body, &data))
	require.Len(t, data.GetResourceSpans(), 1)
	require.Len(t, data.GetResourceSpans()[0].GetScopeSpans(), 1)
	return data.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()
}

// readBack makes the traces of spanreceivertest.Trace from the body of a request. The
// two attributes that name the attempt are the trace's, and the rest the span's.
func readBack(t *testing.T, body []byte) (out []telemetryexport.Trace) {
	t.Helper()
	for _, s := range spansOf(t, body) {
		var attributes []telemetryexport.Attribute
		for _, kv := range s.GetAttributes() {
			attributes = append(attributes, telemetryexport.Attribute{Name: kv.GetKey(), Value: valueOf(t, kv.GetValue())})
		}
		id := telemetryexport.TraceID(s.GetTraceId())
		if len(out) == 0 || out[len(out)-1].ID != id {
			out = append(out, telemetryexport.Trace{ID: id, Attributes: attributes[:2]})
		}
		span := telemetryexport.Span{ID: telemetryexport.SpanID(s.GetSpanId()), Name: s.GetName(),
			Start: time.Unix(0, int64(s.GetStartTimeUnixNano())).UTC(), End: time.Unix(0, int64(s.GetEndTimeUnixNano())).UTC(), //nolint:gosec // G115: times of a test
			Client: s.GetKind() == tracepb.Span_SPAN_KIND_CLIENT, Failed: s.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR,
			Attributes: attributes[2:]}
		if len(s.GetParentSpanId()) > 0 {
			span.Parent = telemetryexport.SpanID(s.GetParentSpanId())
		}
		last := &out[len(out)-1]
		last.Spans = append(last.Spans, span)
	}
	return out
}

func valueOf(t *testing.T, v *commonpb.AnyValue) any {
	t.Helper()
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_IntValue:
		return v.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue
	default:
		t.Fatalf("an attribute has a value of type %T", v)
		return nil
	}
}
