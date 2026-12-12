// Package parsecache holds the Go side of the cross-language parse-cache
// contract. The hydrate-parse-cache initContainer (Python,
// s3-sidecar/parse_cache_fetcher.py) fetches the release-proven
// partial-parse artifact into a dbt pod and reports its outcome on the
// container's termination message; no recipe execution-controller writes
// runs it, since the worker stages a dbt task's parse cache itself.
// Hydrated is also the parse_cache state execution-controller records when
// the worker staged an attempt's parse cache (domain/model/worker_ending.go),
// which reaches run-controller as task_attempts.parse_cache. These constants
// are the single Go source of truth for the three sentinel strings of the
// Python fetcher — the cross-language guard in contract_test.go binds them to
// the Python source so the sides cannot drift silently.
package parsecache

const (
	// ContainerName is the name of the fetcher's initContainer, as the
	// fetcher's docstring names it.
	ContainerName = "hydrate-parse-cache"

	// Hydrated is the termination message the fetcher writes on success (the
	// cache was fetched and written), and the parse_cache state
	// execution-controller records for an attempt whose parse cache the worker
	// staged.
	Hydrated = "hydrated"

	// DegradedPrefix is the termination message prefix the fetcher writes
	// when it falls back to a full parse; the remainder of the message is a
	// human-readable reason, e.g. "degraded:fetch s3://... failed: ...".
	DegradedPrefix = "degraded:"
)
