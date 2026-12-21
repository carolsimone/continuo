// Package nodetelemetry holds the names of node telemetry, what continuo
// learns about one attempt of a task while it runs. They come from spans.yaml,
// the span list, which says what each name means and when it is missing, and
// states the contract of the worker's telemetry port.
package nodetelemetry

//go:generate go run ./cmd/gen-node-telemetry spans.yaml names.gen.go
