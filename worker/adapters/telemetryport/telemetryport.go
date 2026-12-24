// Package telemetryport is the worker's telemetry port: the telemetry process
// of an attempt's pod posts OpenTelemetry's messages to it, as the span list
// says (pkg/nodetelemetry/spans.yaml, "port"). It leaves the decision who may
// send to the service, and tells the worker's time in every answer, so a pod
// can measure how far its machine's clock is off.
package telemetryport

import (
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Handler serves the telemetry port. It answers 200 with an empty body when
// svc took the request, and otherwise says why it did not.
func Handler(svc ports.NodeTelemetry, logger *slog.Logger) http.Handler {
	return &handler{svc: svc, logger: logger, logged: map[telemetry.Reason]time.Time{}}
}

// logEvery is how often the log says that requests are refused for one reason. A
// pod whose requests are refused goes on sending every second.
const logEvery = time.Minute

type handler struct {
	svc    ports.NodeTelemetry
	logger *slog.Logger

	mu sync.Mutex
	// logged is when the log last told of a refusal for each reason.
	logged map[telemetry.Reason]time.Time
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	received := time.Now()
	refusal := h.svc.Take(r.Context(), tokenOf(r), func() (telemetry.Request, *telemetry.Refusal) { return read(w, r) })
	if refusal != nil {
		h.log(r, refusal)
	}
	w.Header().Set(nodetelemetry.PortReceivedAtHeader, nanos(received))
	w.Header().Set(nodetelemetry.PortAnsweredAtHeader, nanos(time.Now()))
	if refusal != nil {
		http.Error(w, refusal.Why, statusOf(refusal.Reason))
		return
	}
	w.WriteHeader(http.StatusOK)
}

// log tells of the refusal of r, at most once every logEvery for its reason.
func (h *handler) log(r *http.Request, refusal *telemetry.Refusal) {
	h.mu.Lock()
	due := time.Since(h.logged[refusal.Reason]) >= logEvery
	if due {
		h.logged[refusal.Reason] = time.Now()
	}
	h.mu.Unlock()
	if due {
		h.logger.Warn("Node telemetry was refused; the next line for this reason comes in a minute at the earliest",
			"reason", string(refusal.Reason), "why", refusal.Why, "from", r.RemoteAddr)
	}
}

// nanos is t as the port's two headers write a time: in nanoseconds since
// 1970-01-01 UTC.
func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// tokenOf is the token r shows, empty when it shows none.
func tokenOf(r *http.Request) string {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return token
}

// statusOf is the HTTP status of a refusal: 401 for a token that is not a valid
// pod token, 403 for one of no live pod, 503 while the worker cannot check any,
// and 413 and 400 for a request that is none of the port's.
func statusOf(reason telemetry.Reason) int {
	switch reason {
	case telemetry.ReasonNoLivePod:
		return http.StatusForbidden
	case telemetry.ReasonKeysUnreadable:
		return http.StatusServiceUnavailable
	case telemetry.ReasonTooLarge:
		return http.StatusRequestEntityTooLarge
	case telemetry.ReasonNotTelemetry:
		return http.StatusBadRequest
	default:
		return http.StatusUnauthorized
	}
}

// read reads what r tells.
func read(w http.ResponseWriter, r *http.Request) (telemetry.Request, *telemetry.Refusal) {
	none := func(format string, args ...any) (telemetry.Request, *telemetry.Refusal) {
		return telemetry.Request{}, telemetry.Refuse(telemetry.ReasonNotTelemetry, format, args...)
	}
	decode := map[string]func([]byte) (telemetry.Request, error){
		nodetelemetry.PortMetricsPath: metricsOf, nodetelemetry.PortTracesPath: tracesOf,
	}[r.URL.Path]
	if decode == nil || r.Method != http.MethodPost {
		return none("the port takes a POST to %s or %s", nodetelemetry.PortMetricsPath, nodetelemetry.PortTracesPath)
	}
	if kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || kind != nodetelemetry.PortContentType {
		return none("the port takes %s", nodetelemetry.PortContentType)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, nodetelemetry.PortBodyLimit))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		return telemetry.Request{}, telemetry.Refuse(telemetry.ReasonTooLarge, "the body has more than %d bytes", nodetelemetry.PortBodyLimit)
	}
	if err != nil {
		return none("the body broke off")
	}
	request, err := decode(body)
	if err != nil {
		return none("the body is no OpenTelemetry message in binary protobuf")
	}
	return request, nil
}
