// Package otlpexport sends the spans of node telemetry export to the address the
// tenant set, as OpenTelemetry over HTTP: a POST with binary protobuf, not
// compressed, to <address>/v1/traces.
//
// It follows no redirect, so the headers of the tenant's Secret, which can hold a
// key, go to that address alone. No error holds the value of a header or a text the
// address answered with, and each request has a connection of its own, because Go
// writes in the log what comes on a connection it keeps for the next request.
package otlpexport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Sender implements ports.SpanReceiver over HTTP.
type Sender struct {
	// transport sends one request and hands back its answer, a redirect too.
	transport  http.RoundTripper
	url        string
	headersDir string
}

var _ ports.SpanReceiver = (*Sender)(nil)

// New returns a Sender to the base address endpoint, through the proxy that
// HTTPS_PROXY and NO_PROXY name for it. headersDir is the folder of the tenant's
// Secret, whose every key is the name of a header and its value the header's; empty
// when there is none. New reads them once, so headers that cannot be sent show at
// start, and each request reads them again, so a key that is changed in the Secret
// needs no restart.
func New(endpoint, headersDir string) (*Sender, error) {
	to, err := url.JoinPath(endpoint, nodetelemetry.PortTracesPath)
	if err != nil {
		return nil, fmt.Errorf("the address of node telemetry export: %w", err)
	}
	s := &Sender{url: to, headersDir: headersDir, transport: http.DefaultTransport.(*http.Transport).Clone()}
	if _, err := s.headers(); err != nil {
		return nil, err
	}
	return s, nil
}

// maxAnswerBytes is how much of an answer is read, more than any receiver needs to
// say how many spans it refused.
const maxAnswerBytes = 64 << 10

// Send implements ports.SpanReceiver.
func (s *Sender) Send(ctx context.Context, traces []telemetryexport.Trace) (refused int, err error) {
	headers, err := s.headers()
	if err != nil {
		return 0, err
	}
	data, spans := encode(traces)
	body, err := proto.Marshal(data)
	if err != nil {
		return 0, fmt.Errorf("%w: they cannot be written as protobuf: %w", ports.ErrSpansRefused, err)
	}
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Close = true
	req.Header.Set("User-Agent", "continuo-worker")
	maps.Copy(req.Header, headers)
	req.Header.Set("Content-Type", nodetelemetry.PortContentType)

	resp, err := s.transport.RoundTrip(req)
	if err != nil {
		return 0, fmt.Errorf("no answer from the address: %w", withoutItsText(err, connected.Load()))
	}
	defer func() { _ = resp.Body.Close() }()
	if status := resp.StatusCode; status < 200 || status > 299 {
		return 0, notTaken(resp)
	}
	// An answer that breaks off still said, with its status, what became of the spans.
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	return min(rejectedSpans(answer), spans), nil
}

// withoutItsText is err, of a request that got no answer, without what the address sent.
// Once the two are connected, Go's error can quote what came back in place of an
// answer, and an address can send a header's value back. So only the kinds of errors
// that quote nothing are told then: of the network, of time and of a closed connection.
func withoutItsText(err error, connected bool) error {
	var network net.Error
	switch {
	case !connected:
		return err
	case errors.As(err, &network):
		return network
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return io.ErrUnexpectedEOF
	default:
		return errors.New("the connection broke, or what came back is no HTTP")
	}
}

// notTaken is the error of an answer that is no success. OpenTelemetry says which of
// them are worth another try.
func notTaken(resp *http.Response) error {
	said := fmt.Errorf("the address answered %d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
	switch resp.StatusCode {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		if after := retryAfter(resp.Header.Get("Retry-After")); after > 0 {
			return &ports.SendLaterError{After: after, Err: said}
		}
		return said
	default:
		return fmt.Errorf("%w: %w", ports.ErrSpansRefused, said)
	}
}

// retryAfter reads the header Retry-After, whole seconds or a time; 0 when it says
// nothing of use.
func retryAfter(header string) time.Duration {
	if seconds, err := strconv.ParseInt(header, 10, 32); err == nil {
		return max(0, time.Duration(seconds)*time.Second)
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(0, time.Until(at))
	}
	return 0
}

// rejectedSpans reads how many spans the answer says the receiver refused, 0 when it
// says nothing of it. The answer is OpenTelemetry's ExportTraceServiceResponse: its
// field 1 is the partial success, whose field 1 is that number.
func rejectedSpans(answer []byte) int {
	rejected, _ := protowire.ConsumeVarint(field(field(answer, protowire.BytesType), protowire.VarintType))
	return int(max(0, min(int64(rejected), 1<<30))) //nolint:gosec // G115: a negative number stays one, and counts as 0
}

// field is the value of field 1 of the protobuf message msg, when it has that type:
// the bytes of a message, or the varint as it is written. It is empty when msg has no
// such field or is no protobuf.
func field(msg []byte, typ protowire.Type) (value []byte) {
	for len(msg) > 0 {
		number, is, n := protowire.ConsumeTag(msg)
		if n < 0 {
			return nil
		}
		size := protowire.ConsumeFieldValue(number, is, msg[n:])
		if size < 0 {
			return nil
		}
		if number == 1 && is == typ {
			value = msg[n : n+size]
			if typ == protowire.BytesType {
				value, _ = protowire.ConsumeBytes(value)
			}
		}
		msg = msg[n+size:]
	}
	return value
}

// ownHeaders are the headers a request sets itself, or that belong to its connection,
// which the Secret cannot hold.
var ownHeaders = []string{"Connection", "Content-Encoding", "Content-Length", "Content-Type", "Host", "Trailer", "Transfer-Encoding", "Upgrade"}

// headers reads the headers of the tenant's Secret from its folder, nil when there is
// no Secret. Its errors name the key, never the value.
func (s *Sender) headers() (http.Header, error) {
	if s.headersDir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(s.headersDir)
	if err != nil {
		return nil, fmt.Errorf("read the headers of node telemetry export: %w", err)
	}
	secret := map[string]string{}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "..") {
			continue // what Kubernetes itself keeps in the folder of a Secret
		}
		raw, err := os.ReadFile(filepath.Join(s.headersDir, name)) //nolint:gosec // G304: a file of the folder the install names
		if err != nil {
			return nil, fmt.Errorf("read the headers of node telemetry export: %w", err)
		}
		secret[name] = string(raw)
	}
	out, err := headersOf(secret)
	if err != nil {
		return nil, fmt.Errorf("the headers of node telemetry export: %w", err)
	}
	return out, nil
}

// headersOf are the headers of a Secret with these keys and values. The keys tell upper
// case from lower case and the names of headers do not, so two keys can name one header:
// only one of the two values would go out, and which one would be a matter of chance.
func headersOf(secret map[string]string) (http.Header, error) {
	out := http.Header{}
	for name, value := range secret {
		value = strings.TrimSuffix(strings.TrimSuffix(value, "\n"), "\r")
		switch {
		case !httpguts.ValidHeaderFieldName(name):
			return nil, fmt.Errorf("the key %q of the Secret is no name of an HTTP header", name)
		case slices.Contains(ownHeaders, http.CanonicalHeaderKey(name)):
			return nil, fmt.Errorf("the worker sets the header %s itself, so the Secret cannot hold it", name)
		case out.Get(name) != "":
			return nil, fmt.Errorf("two keys of the Secret name the header %s, whose name is the same in upper and lower case", http.CanonicalHeaderKey(name))
		case value == "" || !httpguts.ValidHeaderFieldValue(value):
			return nil, fmt.Errorf("the value of the key %s of the Secret is empty or has a character that an HTTP header cannot have, such as a line break", name)
		}
		out.Set(name, value)
	}
	if len(out) == 0 {
		return nil, errors.New("the Secret holds no key")
	}
	return out, nil
}

// encode writes traces as OpenTelemetry's message, and says how many spans it has.
func encode(traces []telemetryexport.Trace) (*tracepb.TracesData, int) {
	var spans []*tracepb.Span
	for _, trace := range traces {
		for _, s := range trace.Spans {
			spans = append(spans, spanOf(trace, s))
		}
	}
	from := attributesOf([]telemetryexport.Attribute{{Name: nodetelemetry.AttrServiceName, Value: nodetelemetry.ServiceNameContinuo}})
	return &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{Resource: &resourcepb.Resource{Attributes: from},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}}}, len(spans)
}

func spanOf(trace telemetryexport.Trace, s telemetryexport.Span) *tracepb.Span {
	out := &tracepb.Span{TraceId: trace.ID[:], SpanId: s.ID[:], Name: s.Name, Kind: tracepb.Span_SPAN_KIND_INTERNAL,
		StartTimeUnixNano: nanos(s.Start), EndTimeUnixNano: nanos(s.End), Attributes: attributesOf(trace.Attributes, s.Attributes)}
	if s.Parent != (telemetryexport.SpanID{}) {
		out.ParentSpanId = s.Parent[:]
	}
	if s.Client {
		out.Kind = tracepb.Span_SPAN_KIND_CLIENT
	}
	if s.Failed {
		out.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR}
	}
	return out
}

func nanos(at time.Time) uint64 { return uint64(max(0, at.UnixNano())) } //nolint:gosec // G115: never below zero

func attributesOf(lists ...[]telemetryexport.Attribute) []*commonpb.KeyValue {
	var out []*commonpb.KeyValue
	for _, a := range slices.Concat(lists...) {
		kv := &commonpb.KeyValue{Key: a.Name, Value: &commonpb.AnyValue{}}
		switch v := a.Value.(type) {
		case string:
			kv.Value.Value = &commonpb.AnyValue_StringValue{StringValue: v}
		case int64:
			kv.Value.Value = &commonpb.AnyValue_IntValue{IntValue: v}
		case float64:
			kv.Value.Value = &commonpb.AnyValue_DoubleValue{DoubleValue: v}
		case bool:
			kv.Value.Value = &commonpb.AnyValue_BoolValue{BoolValue: v}
		}
		out = append(out, kv)
	}
	return out
}
