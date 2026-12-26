package ports

import "time"

// QuotaMetrics counts what each tenant's quota let through on the worker port
// and how long it held the tenant back.
type QuotaMetrics interface {
	// FileBytes counts n bytes of a file the tenant's worker fetched or
	// delivered (direction).
	FileBytes(tenant, direction string, n int)
	// OutputBytes counts n bytes of the live output of the tenant's
	// containers, or of the live numbers of its attempts.
	OutputBytes(tenant string, n int)
	// Waited counts d, a time the tenant's quota of kind quota held one of
	// its worker's streams back.
	Waited(tenant, quota string, d time.Duration)
}
