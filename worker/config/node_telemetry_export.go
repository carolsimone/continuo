package config

import (
	"os"
	"regexp"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
)

// NodeTelemetryExportPattern is what the address of node telemetry export must match,
// the chart's worker.nodeTelemetryExport.endpoint pattern: http:// or https://, a host
// name or an IPv4 address, and after them a port and a path when there are any. It
// takes no user name, password, query or fragment, so nothing secret is in it.
const NodeTelemetryExportPattern = `^https?://[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?` +
	`(:([1-9][0-9]{0,3}|[1-5][0-9]{4}|6[0-4][0-9]{3}|65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5]))?(/[A-Za-z0-9._~+@:=,/-]*)?$`

// NodeTelemetryExportNotPattern is what the address must not match, the "not" of the
// chart's schema: the path the worker adds to it.
const NodeTelemetryExportNotPattern = `/v1/traces/*$`

var (
	exportEndpoint    = regexp.MustCompile(NodeTelemetryExportPattern)
	exportEndpointNot = regexp.MustCompile(NodeTelemetryExportNotPattern)
)

// NodeTelemetryExport is where the worker sends the spans of its attempts.
type NodeTelemetryExport struct {
	// Endpoint is the base address of the tenant's OpenTelemetry receiver
	// (WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT); empty: the export is off.
	Endpoint string
	// HeadersDir is the folder the Secret with the headers of each request is mounted
	// at (WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR); empty: there is none.
	HeadersDir string
}

// nodeTelemetryExport reads the two settings of node telemetry export. A message never
// repeats the address, which can hold a password by mistake.
func nodeTelemetryExport(v *pkgconfig.Validator) NodeTelemetryExport {
	export := NodeTelemetryExport{Endpoint: os.Getenv("WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT"),
		HeadersDir: os.Getenv("WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR")}
	switch {
	case export.Endpoint == "" && export.HeadersDir != "":
		v.Add("WORKER_NODE_TELEMETRY_EXPORT_HEADERS_DIR (set without WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT: there is no address to send the headers to)")
	case export.Endpoint == "":
	case exportEndpointNot.MatchString(export.Endpoint):
		v.Add("WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT (invalid value: leave out /v1/traces, which the worker adds)")
	case !exportEndpoint.MatchString(export.Endpoint):
		v.Add("WORKER_NODE_TELEMETRY_EXPORT_ENDPOINT (invalid value: expected http:// or https://, a host, and a port and a path when it has them," +
			" with no user name, password, query or fragment)")
	}
	return export
}
